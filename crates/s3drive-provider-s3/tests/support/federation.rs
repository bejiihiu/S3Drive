//! A **pool of real endpoints**, for the live federation matrix.
//!
//! [`super::ProviderEnv`] owns the `S3DRIVE_IT_*` contract and builds one `S3Store`;
//! this module arranges one or two of those endpoints into the thing the mount
//! actually holds — a [`FederatedStore`] — the way `s3drive_cli::engine::open_pool`
//! does it: a catalog file, one adapter per member, a capacity source, and the real
//! placement engine. Nothing here is a second implementation of the pool; every
//! decision the matrix exercises is taken by the production code, and the harness
//! only wires it.
//!
//! ## The environment
//!
//! Member 1 is the provider suite's own contract (`S3DRIVE_IT_ENDPOINT/_REGION/
//! _BUCKET/_KEY/_SECRET`), and an unset endpoint is the same skip the provider suite
//! prints — the two live suites share one env contract on purpose, so a box that can
//! run one can run the other.
//!
//! A second member comes from `S3DRIVE_IT_ENDPOINT_2/_REGION_2/_BUCKET_2/_KEY_2/
//! _SECRET_2`. When only `S3DRIVE_IT_BUCKET_2` is given the second member is a
//! second **bucket on the same endpoint** with the first member's credentials, which
//! is a legal two-member pool (a member is an endpoint *and* a bucket) and the only
//! shape a single-endpoint fixture can offer. The shape that actually ran is printed,
//! never implied.
//!
//! ## Scratch space
//!
//! Every test works under `it/<run-uuid>/fed/<test>/`, the provider suite's own
//! prefix scheme, and cleans up through the pool (which is what removes a member's
//! bytes) *and* through each member (which catches an object a failed run wrote
//! before its catalog row committed).

#![allow(dead_code)]

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use s3drive_capacity::{CapacityError, CapacityPolicy, MemberCapacity, PoolLimits, PoolMember};
use s3drive_catalog::federation::objects;
use s3drive_catalog::federation::{LocationRow, ObjectRow, PoolCatalog, PoolMeta};
use s3drive_federation::{CapacitySource, CatalogHandle, FederatedStore, FederatedStoreBuilder};
use s3drive_placement::PlacementEngine;
use s3drive_pool::{
    Endpoint, HostPolicy, MemberHealth, MemberId, MemberLifecycle, MemberSet, MemberSpec,
    MetadataPolicy, Placement, PlacementCandidate, PlacementDecision, PlacementError,
    PlacementPolicy, PlacementRequest, Pool, PoolId, ProviderKind, Strategy,
};
use s3drive_storage::{
    ConditionalWriteSupport, DeleteRequest, ListRequest, ObjectStore, StorageError,
};
use s3drive_testkit::TestDir;
use tokio_util::sync::CancellationToken;

use super::ProviderEnv;

/// How much each member claims it can hold. Admission is the document's arithmetic,
/// so the number only has to be bigger than anything the matrix writes.
const MEMBER_LIMIT: u64 = 64 * 1024 * 1024 * 1024;

/// Which members the pool is built from, and how the members and the document are
/// made to disagree with what the endpoint really does.
#[derive(Debug, Clone, Copy)]
pub struct Shape {
    /// One or two members. Two needs `S3DRIVE_IT_BUCKET_2` (or the `_2` endpoint).
    pub members: usize,
    /// The second member's *adapter* reports conditional writes as unavailable — the
    /// profile a probe gives an endpoint that ignores `If-None-Match`.
    pub second_unavailable: bool,
    /// The second member's *document* still claims it honours conditions. Together
    /// with `second_unavailable` this is the lying document the write path has to
    /// catch by itself.
    pub second_document_lies: bool,
    /// Make the chooser pick this member first, ignoring the condition filter. The
    /// only way to reach the second lock when the document lies.
    pub prefer: Option<&'static str>,
}

impl Shape {
    /// The legal smallest pool.
    #[must_use]
    pub fn single() -> Self {
        Self {
            members: 1,
            second_unavailable: false,
            second_document_lies: false,
            prefer: None,
        }
    }

    /// Two members, both honest.
    #[must_use]
    pub fn two() -> Self {
        Self {
            members: 2,
            ..Self::single()
        }
    }
}

/// One member of the live pool: the endpoint it talks to, and the store the pool
/// holds for it (the same `Arc`, so a test can ask the member directly what it has).
pub struct LiveMember {
    /// The pool's name for it (`m1`, `m2`).
    pub id: MemberId,
    /// The bucket this member writes to.
    pub bucket: String,
    /// The base URL, for the printed line.
    pub endpoint: String,
    /// The adapter the pool holds.
    pub store: Arc<dyn ObjectStore>,
}

/// A pool over real endpoints, with a catalog on disk and a scratch prefix of its own.
pub struct LivePool {
    store: FederatedStore,
    shared: Arc<Mutex<PoolCatalog>>,
    members: Vec<LiveMember>,
    specs: Vec<MemberSpec>,
    shape: Shape,
    catalog_path: std::path::PathBuf,
    prefix: String,
    /// Held last, and shared with any [`LivePool::reopen`]: the catalog and the members
    /// must be gone before the directory is.
    _dir: Arc<TestDir>,
}

impl LivePool {
    /// Build the pool, or print why this box cannot.
    ///
    /// `None` means the test must return without asserting anything: either no
    /// endpoint is configured (the provider suite's own `SKIP` line says so) or the
    /// shape needs a second member that the environment does not offer.
    pub async fn open(test: &str, shape: Shape) -> Option<Self> {
        let first = ProviderEnv::load()?;
        let second = if shape.members > 1 {
            match second_member(&first) {
                Some(second) => Some(second),
                None => {
                    println!(
                        "SKIP fed_live[{test}]: a two-member pool needs a second bucket or \
                         endpoint -- set S3DRIVE_IT_BUCKET_2 (same endpoint, first member's \
                         credentials) or S3DRIVE_IT_ENDPOINT_2/_BUCKET_2/_KEY_2/_SECRET_2, so \
                         nothing about a real two-member pool was verified here"
                    );
                    return None;
                }
            }
        } else {
            None
        };

        let mut members: Vec<LiveMember> = Vec::new();
        for (index, env) in std::iter::once(&first).chain(second.as_ref()).enumerate() {
            let id = MemberId::new(format!("m{}", index + 1)).expect("m1/m2 are member ids");
            let unavailable = index == 1 && shape.second_unavailable;
            let conditional = if unavailable {
                ConditionalWriteSupport::Unavailable
            } else {
                ConditionalWriteSupport::Confirmed
            };
            members.push(LiveMember {
                id,
                bucket: env.bucket.clone(),
                endpoint: env.endpoint.clone(),
                store: Arc::new(env.store(conditional)),
            });
        }

        let specs: Vec<MemberSpec> = members
            .iter()
            .enumerate()
            .map(|(index, member)| spec(member, index == 1 && shape.second_document_lies))
            .collect();
        let now = now_ms();
        let dir = Arc::new(TestDir::new("fed-live"));
        let catalog_path = dir.join("catalog.db");
        let shared = Arc::new(Mutex::new(
            PoolCatalog::open(&catalog_path, PoolMeta::new("fed-live"), now)
                .expect("open the pool catalog on a fresh file"),
        ));
        let store = assemble(&shared, &specs, &members, shape, now);

        println!(
            "RUN  fed_live[{test}]: pool of {} over {} ({})",
            members.len(),
            members
                .iter()
                .map(|member| format!(
                    "{}={}/{}{}",
                    member.id.as_str(),
                    member.endpoint,
                    member.bucket,
                    if shape.second_unavailable && member.id.as_str() == "m2" {
                        " [adapter: conditional writes unavailable]"
                    } else {
                        ""
                    }
                ))
                .collect::<Vec<_>>()
                .join(" "),
            shape_of(shape)
        );

        Some(Self {
            store,
            shared,
            members,
            specs,
            shape,
            catalog_path,
            prefix: format!("it/{}/fed/{test}", super::RUN_ID.as_str()),
            _dir: dir,
        })
    }

    /// Open the pool again over the same catalog file and the same members — what
    /// `mount <pool>` does before a drive letter exists, and what an unmount followed
    /// by a mount is.
    #[must_use]
    pub fn reopen(&self) -> Self {
        let now = now_ms();
        let shared = Arc::new(Mutex::new(
            PoolCatalog::open(&self.catalog_path, PoolMeta::new("fed-live"), now)
                .expect("the catalog reopens"),
        ));
        let store = assemble(&shared, &self.specs, &self.members, self.shape, now);
        Self {
            store,
            shared,
            members: self
                .members
                .iter()
                .map(|member| LiveMember {
                    id: member.id.clone(),
                    bucket: member.bucket.clone(),
                    endpoint: member.endpoint.clone(),
                    store: Arc::clone(&member.store),
                })
                .collect(),
            specs: self.specs.clone(),
            shape: self.shape,
            catalog_path: self.catalog_path.clone(),
            prefix: self.prefix.clone(),
            _dir: Arc::clone(&self._dir),
        }
    }

    /// The scratch prefix every key of this test lives under.
    #[must_use]
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// The store the engine actually holds.
    #[must_use]
    pub fn store(&self) -> &FederatedStore {
        &self.store
    }

    /// One member, in the order the pool was built.
    #[must_use]
    pub fn member(&self, index: usize) -> &LiveMember {
        &self.members[index]
    }

    /// Every member, in build order.
    #[must_use]
    pub fn members(&self) -> &[LiveMember] {
        &self.members
    }

    /// The catalog, for the rebalancer's own context (it wants the same connection
    /// the store holds, not a second view of the pool).
    #[must_use]
    pub fn shared_catalog(&self) -> Arc<Mutex<PoolCatalog>> {
        Arc::clone(&self.shared)
    }

    /// A key inside this test's scratch prefix.
    #[must_use]
    pub fn key(&self, name: &str) -> s3drive_core::ObjectKey {
        s3drive_core::ObjectKey::new(format!("{}/{name}", self.prefix))
            .expect("scratch key is a valid object key")
    }

    /// The pool's row and copy rows for one key, straight from the catalog.
    pub async fn rows(
        &self,
        key: &s3drive_core::ObjectKey,
    ) -> (Option<ObjectRow>, Vec<LocationRow>) {
        let raw = key.as_str().to_owned();
        self.store
            .catalog()
            .read(move |catalog| {
                catalog.read(|conn| {
                    Ok((
                        objects::object_get(conn, &raw)?,
                        objects::locations_of(conn, &raw)?,
                    ))
                })
            })
            .await
            .expect("the pool catalog answers")
    }

    /// What the catalog's ledger counts as used on one member.
    pub async fn ledger_used(&self, member: &str) -> u64 {
        let id = member.to_owned();
        let rows = self
            .store
            .catalog()
            .with_pool(|catalog| catalog.member_capacities())
            .await
            .expect("the catalog answers");
        rows.expect("the ledger answers")
            .into_iter()
            .find(|row| row.member_id == id)
            .map_or(0, |row| row.indexed_used)
    }

    /// A token nothing cancels, for tests that are not about cancellation.
    #[must_use]
    pub fn cancel(&self) -> CancellationToken {
        CancellationToken::new()
    }

    /// Drop everything this run wrote: through the pool first (that is what removes
    /// a member's bytes and its catalog row), then straight at each member (which
    /// catches bytes a crash left with no row to name them).
    pub async fn cleanup(&self) {
        let mut continuation: Option<String> = None;
        loop {
            let request = ListRequest {
                prefix: self.prefix.clone(),
                delimiter: None,
                max_keys: 1000,
                continuation_token: continuation.clone(),
            };
            let page = match self.store.list_page(request, self.cancel()).await {
                Ok(page) => page,
                Err(error) => {
                    println!("cleanup: the pool refused to list {}: {error}", self.prefix);
                    break;
                }
            };
            for entry in &page.entries {
                let _ = self
                    .store
                    .delete(DeleteRequest::new(entry.key.clone()), self.cancel())
                    .await;
            }
            match page.next_continuation_token {
                Some(next) if page.is_truncated => continuation = Some(next),
                _ => break,
            }
        }

        for member in &self.members {
            let mut continuation: Option<String> = None;
            loop {
                let request = ListRequest {
                    prefix: self.prefix.clone(),
                    delimiter: None,
                    max_keys: 1000,
                    continuation_token: continuation,
                };
                let page = match member.store.list_page(request, self.cancel()).await {
                    Ok(page) => page,
                    Err(error) => {
                        println!(
                            "cleanup: {} refused to list {}: {error}",
                            member.id.as_str(),
                            self.prefix
                        );
                        break;
                    }
                };
                for entry in &page.entries {
                    let _ = member
                        .store
                        .delete(DeleteRequest::new(entry.key.clone()), self.cancel())
                        .await;
                }
                match page.next_continuation_token {
                    Some(next) if page.is_truncated => continuation = Some(next),
                    _ => break,
                }
            }
        }
    }
}

/// What the member's bucket holds under one physical key, asked of the member
/// directly — the wire-level answer the pool's catalog cannot fake.
pub async fn member_has(member: &LiveMember, key: &str) -> bool {
    let key = s3drive_core::ObjectKey::new(key.to_owned()).expect("a physical key");
    let asked = key.as_str().to_owned();
    match member
        .store
        .head(
            s3drive_storage::HeadRequest::new(key),
            CancellationToken::new(),
        )
        .await
    {
        Ok(_) => true,
        Err(StorageError::NotFound { .. }) => false,
        Err(error) => panic!(
            "member {} could not answer for {asked}: {error} -- a test that cannot ask is not a \
             test that proved anything",
            member.id.as_str()
        ),
    }
}

/// The document, the adapters and the real placement engine, wired into a store — the
/// same construction `s3drive_cli::engine::open_pool` performs, without the CLI.
fn assemble(
    shared: &Arc<Mutex<PoolCatalog>>,
    specs: &[MemberSpec],
    members: &[LiveMember],
    shape: Shape,
    now: u64,
) -> FederatedStore {
    let pool = Pool::new(
        PoolId::new("fed-live").expect("a pool id"),
        MemberSet::new(specs.to_vec()).expect("two distinct places are a member set"),
        MetadataPolicy::new(MemberId::new("m1").expect("the control member is m1")),
    )
    .expect("the document is valid");

    let placement: Arc<dyn Placement> = match shape.prefer {
        Some(member) => Arc::new(Prefer(member)),
        None => Arc::new(
            PlacementEngine::new(PlacementPolicy::new(Strategy::Balanced))
                .expect("a policy with one strategy and no rules")
                .with_control_member(MemberId::new("m1").expect("m1"))
                .with_reserved_prefix(&pool.reserved_prefix)
                .expect("no rule names the reserved prefix"),
        ),
    };

    let mut builder = FederatedStoreBuilder::new(
        pool,
        CatalogHandle::from_shared(Arc::clone(shared)),
        Arc::new(Ledger::of(specs)),
        placement,
    );
    for (member, spec) in members.iter().zip(specs.iter()) {
        builder = builder.member(spec.clone(), Arc::clone(&member.store));
    }
    builder.build(now).expect("the pool is complete")
}

/// The second member's environment, or a printed reason why there is none.
fn second_member(first: &ProviderEnv) -> Option<ProviderEnv> {
    if let Some(endpoint) = super::non_empty("S3DRIVE_IT_ENDPOINT_2") {
        return Some(ProviderEnv {
            endpoint,
            region: super::non_empty("S3DRIVE_IT_REGION_2").unwrap_or_else(|| first.region.clone()),
            bucket: super::required("S3DRIVE_IT_BUCKET_2"),
            access_key: super::required("S3DRIVE_IT_KEY_2"),
            secret_key: super::required("S3DRIVE_IT_SECRET_2"),
            provider: super::non_empty("S3DRIVE_IT_PROVIDER_2")
                .unwrap_or_else(|| first.provider.clone()),
        });
    }
    // one endpoint, two buckets: a legal two-member pool, and the only two-member
    // shape a single-endpoint fixture can offer
    let bucket = super::non_empty("S3DRIVE_IT_BUCKET_2")?;
    Some(ProviderEnv {
        bucket,
        ..first.clone()
    })
}

/// One member's spec: the document's own words, which may or may not match what the
/// adapter reports.
fn spec(member: &LiveMember, document_lies: bool) -> MemberSpec {
    // a local fixture speaks plain http on loopback; a real provider endpoint is https
    // and gets the strict policy. The document says which, the same way `probe` writes it.
    let policy = if member.endpoint.starts_with("http://") {
        HostPolicy::strict().with_insecure()
    } else {
        HostPolicy::strict()
    };
    let mut spec = MemberSpec::builder(
        member.id.clone(),
        ProviderKind::S3,
        Endpoint::parse(&member.endpoint, &policy).expect("the env endpoint is a URL"),
        policy,
        "us-east-1",
        member.bucket.clone(),
    )
    .build()
    .expect("a member spec needs nothing else");
    spec.capacity_limit = Some(MEMBER_LIMIT);
    // the control member must confirm conditions, and a pool that writes to a member
    // requires it too -- so a document that claims a liar is confirmed is exactly the
    // case where the adapter's own matrix has to be the second lock
    spec.conditional_writes = if document_lies || member.id.as_str() != "m2" {
        s3drive_pool::ConditionalWriteSupport::Confirmed
    } else {
        s3drive_pool::ConditionalWriteSupport::Unavailable
    };
    spec
}

fn shape_of(shape: Shape) -> String {
    let mut parts = vec![format!("{} member(s)", shape.members)];
    if shape.second_unavailable {
        parts.push("m2 adapter reports conditions unavailable".to_owned());
    }
    if shape.second_document_lies {
        parts.push("m2 document claims confirmed".to_owned());
    }
    if let Some(member) = shape.prefer {
        parts.push(format!("chooser prefers {member}"));
    }
    parts.join(", ")
}

/// The pool's capacity arithmetic, over the members the document describes.
///
/// A mounted pool reads these rows from the catalog's ledger. Here the numbers are
/// the document's claim (every member empty), which is enough for admission — the
/// matrix is about the seam, the catalog and the revision, not about the budget. The
/// one place real numbers matter (the rebalancer's plan) reads the ledger itself.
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

/// A chooser that picks a named member and ignores every filter.
///
/// The lying-document case needs exactly this: production placement would refuse the
/// member on the document's claim alone, so the test bypasses placement to prove the
/// *second* lock — the adapter's own matrix — is what stops the write.
struct Prefer(&'static str);

impl Placement for Prefer {
    fn choose(
        &self,
        request: &PlacementRequest<'_>,
        candidates: &[PlacementCandidate],
    ) -> Result<PlacementDecision, PlacementError> {
        let free = |candidate: &&PlacementCandidate| !request.exclude.contains(&candidate.id);
        candidates
            .iter()
            .find(|candidate| candidate.id.as_str() == self.0 && free(candidate))
            .or_else(|| candidates.iter().find(free))
            .map(|candidate| PlacementDecision::in_place(candidate.id.clone()))
            .ok_or(PlacementError::NoCandidate {
                reason: s3drive_pool::FilterMask::EMPTY,
                considered: 0,
            })
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

/// A whole-object read request, the shape every row of the matrix uses.
#[must_use]
pub fn whole(key: s3drive_core::ObjectKey) -> s3drive_storage::GetRangeRequest {
    s3drive_storage::GetRangeRequest::new(key, s3drive_core::ByteRange::open_ended(0))
}

/// A create-new put, which is what a pool write always carries.
#[must_use]
pub fn creating(key: s3drive_core::ObjectKey, bytes: &[u8]) -> s3drive_storage::PutRequest {
    let mut request = s3drive_storage::PutRequest::new(key, bytes::Bytes::copy_from_slice(bytes));
    request.condition = s3drive_core::WriteCondition::CreateNew;
    request
}

/// The etag text of a revision, when it has one.
#[must_use]
pub fn etag_text(revision: &s3drive_core::Revision) -> Option<String> {
    revision.etag.as_ref().map(|etag| etag.as_str().to_owned())
}

/// A short sleep, only for the one row that asks whether anything moved on its own.
#[must_use]
pub fn settle() -> Duration {
    Duration::from_millis(150)
}
