//! The pool assembly over a fake member fleet: no live mount, no network.
//!
//! Every test here builds the same things the mount path builds -- a v3 chunk
//! catalog, a real [`s3drive_fleet::Fleet`] over [`FakeMember`]s, the control
//! plane and the chunk store -- and then asks one question of the result. A
//! fake adapter supplies both the member stores and the control chain secret,
//! so the whole door is exercised without DPAPI or a bucket.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use s3drive_capacity::{CapacityMode, Protection};
use s3drive_catalog::pool::PoolCatalog;
use s3drive_catalog::pool::PoolMeta;
use s3drive_config::pool::PoolMember as MemberEntry;
use s3drive_config::{ByteSize, Config, PoolConfig};
use s3drive_core::{ObjectKey, WriteCondition};
use s3drive_fault_tests::fleet::{FakeMember, MemberProfile};
use s3drive_fleet::PoolReloader as _;
use s3drive_pool::MemberId;
use s3drive_storage::{CreateMultipartRequest, GetRangeRequest, ObjectStore, PutRequest};
use s3drive_testkit::TestDir;
use s3drive_winfsp::volume::VolumeCapacity as _;
use tokio_util::sync::CancellationToken;

use super::super::{PoolVolume, Prepared, Stores, Volume, pool_notices, pool_settle, take_lock};
use super::{
    Adapters, Assembly, AssemblyError, Capacity, DocumentReloader, Providers, open_catalog,
    open_intents,
};
use crate::engine::Layout;
use crate::error::CliError;
use crate::recovery::Recovery;

/// The instant every test stamps its catalog with.
const NOW: u64 = 1_000_000;

/// A pool of two members in two declared failure domains, each with `limit`
/// bytes (or none at all).
fn document(limit: Option<u64>) -> PoolConfig {
    document_with_chunks(limit, "")
}

/// The same document with extra `[chunks]` keys.
fn document_with_chunks(limit: Option<u64>, chunks: &str) -> PoolConfig {
    let limit = limit.map_or_else(String::new, |bytes| format!("capacity_limit = {bytes}\n"));
    let chunks = if chunks.is_empty() {
        String::new()
    } else {
        format!("\n[chunks]\n{chunks}\n")
    };
    let text = format!(
        r#"
name = "bulk"
drive_letter = "U:"
consistency = "exclusive"

[capacity]
mode = "quota"
{chunks}
[metadata]
member = "aws"

[[members]]
id = "aws"
provider = "s3"
endpoint = "https://s3.example.com"
bucket = "pool-aws"
failure_domain = "named:aws"
{limit}
[members.capabilities]
conditional_writes = "confirmed"

[[members]]
id = "cold"
provider = "s3"
endpoint = "https://s3.example.com"
bucket = "pool-cold"
failure_domain = "named:cold"
{limit}
[members.capabilities]
conditional_writes = "confirmed"
"#
    );
    toml::from_str(&text).unwrap()
}

/// The same two members on one bucket, separated only by their configured key
/// prefixes.
fn document_with_prefixes() -> PoolConfig {
    let text = r#"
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
endpoint = "https://shared.example.com"
bucket = "shared-bucket"
prefix = "data/aws/"
failure_domain = "named:aws"
capacity_limit = 100000
[members.capabilities]
conditional_writes = "confirmed"

[[members]]
id = "cold"
provider = "s3"
endpoint = "https://shared.example.com"
bucket = "shared-bucket"
prefix = "data/cold/"
failure_domain = "named:cold"
capacity_limit = 100000
[members.capabilities]
conditional_writes = "confirmed"
"#;
    toml::from_str(text).unwrap()
}

/// Member adapters and the control chain secret, looked up by id.
struct FakeAdapters {
    by_id: BTreeMap<String, Arc<dyn ObjectStore>>,
    secret: Result<Option<Vec<u8>>, String>,
}

impl FakeAdapters {
    fn new() -> Self {
        Self {
            by_id: BTreeMap::new(),
            secret: Ok(Some(b"test-control-secret".to_vec())),
        }
    }

    fn add(&mut self, member: &str, store: Arc<dyn ObjectStore>) {
        self.by_id.insert(member.to_owned(), store);
    }
}

impl Adapters for FakeAdapters {
    fn store(
        &self,
        entry: &MemberEntry,
        _config: &Config,
        _data_dir: &Path,
    ) -> Result<Arc<dyn ObjectStore>, CliError> {
        self.by_id.get(&entry.id).cloned().ok_or_else(|| {
            CliError::PoolMount(format!(
                "member {:?} has no sealed keys in this test",
                entry.id
            ))
        })
    }

    fn chain_secret(
        &self,
        _entry: &MemberEntry,
        _data_dir: &Path,
    ) -> Result<Option<Vec<u8>>, String> {
        self.secret.clone()
    }
}

struct Fixture {
    catalog_path: PathBuf,
    document: PoolConfig,
    config: Config,
    aws: Arc<FakeMember>,
    cold: Arc<FakeMember>,
    adapters: Arc<FakeAdapters>,
    assembly: Assembly,
    /// Last field on purpose: the catalog's connection has to be dropped before
    /// the directory can be removed on Windows (`os error 32` otherwise).
    dir: TestDir,
}

impl Fixture {
    fn new(limit: Option<u64>) -> Self {
        Self::with_document(
            document(limit),
            MemberProfile::new("aws").domain("aws"),
            MemberProfile::new("cold").domain("cold"),
        )
    }

    fn with_document(
        document: PoolConfig,
        aws_profile: MemberProfile,
        cold_profile: MemberProfile,
    ) -> Self {
        let config = Config::default();
        let dir = TestDir::new("cli-pool-chunk");
        let layout = Layout::under(dir.path());
        let aws = Arc::new(FakeMember::new(aws_profile));
        let cold = Arc::new(FakeMember::new(cold_profile));
        let mut adapters = FakeAdapters::new();
        adapters.add("aws", Arc::clone(&aws) as Arc<dyn ObjectStore>);
        adapters.add("cold", Arc::clone(&cold) as Arc<dyn ObjectStore>);
        let adapters = Arc::new(adapters);
        let assembly = super::open("bulk", &document, &config, &layout, NOW, adapters.as_ref())
            .map_err(|error| panic!("assembly refused: {error}"))
            .unwrap();
        let catalog_path = layout.pool_catalog("bulk");
        Self {
            catalog_path,
            document,
            config,
            aws,
            cold,
            adapters,
            assembly,
            dir,
        }
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Runtime::new().unwrap()
    }

    /// One file through the chunk store seam.
    fn put(&self, key: &str, bytes: &[u8]) {
        Self::runtime().block_on(async {
            self.assembly
                .store()
                .put(put_request(key, bytes), CancellationToken::new())
                .await
                .unwrap();
        });
    }

    fn read(&self, key: &str) -> Vec<u8> {
        let data = Self::runtime().block_on(async {
            self.assembly
                .store()
                .get_range(
                    GetRangeRequest::new(
                        ObjectKey::new(key).unwrap(),
                        s3drive_core::ByteRange::open_ended(0),
                    ),
                    CancellationToken::new(),
                )
                .await
                .unwrap()
        });
        data.data.to_vec()
    }

    /// A stale prepare transaction row, as a crash before anything landed
    /// leaves it. Recovery must roll it back.
    fn insert_stale_prepare_txn(&self) {
        let mut guard = self.assembly.catalog().lock().unwrap();
        guard
            .write_immediate(|tx| {
                tx.execute(
                    "INSERT INTO chunk_transactions (id, kind, file_key, file_ref, base_generation,
                         new_generation, state, chunk_size, size, created_at_ms, touched_at_ms)
                     VALUES ('01900000-0000-7000-8000-000000000001', 'put', 's3drive/data/x',
                         'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
                         0, 1, 'prepare', 16777216, 0, 1, 1)",
                    [],
                )?;
                Ok::<(), rusqlite::Error>(())
            })
            .unwrap();
    }

    fn txn_state(&self, id: &str) -> String {
        let guard = self.assembly.catalog().lock().unwrap();
        guard
            .read_with(|conn| {
                conn.query_row(
                    "SELECT state FROM chunk_transactions WHERE id = ?1",
                    rusqlite::params![id],
                    |row| row.get(0),
                )
            })
            .unwrap()
    }

    /// Leave a stale multipart upload behind: the row and its prepare txn are
    /// both open, touched long before the stale window.
    fn leave_stale_upload(&self) -> String {
        let upload_id = Self::runtime()
            .block_on(async {
                self.assembly
                    .store()
                    .create_multipart(
                        CreateMultipartRequest::new(ObjectKey::new("s3drive/data/up").unwrap()),
                        CancellationToken::new(),
                    )
                    .await
                    .unwrap()
                    .upload_id
            })
            .to_string();
        let mut guard = self.assembly.catalog().lock().unwrap();
        guard
            .write_immediate(|tx| {
                tx.execute(
                    "UPDATE chunk_uploads SET touched_at_ms = 1 WHERE upload_id = ?1",
                    rusqlite::params![upload_id],
                )?;
                tx.execute(
                    "UPDATE chunk_transactions SET touched_at_ms = 1 WHERE upload_id = ?1",
                    rusqlite::params![upload_id],
                )?;
                Ok::<(), rusqlite::Error>(())
            })
            .unwrap();
        upload_id
    }

    /// The stores a mount hands to the lock step.
    fn stores(&self) -> Stores {
        Stores::Pool {
            store: Arc::clone(self.assembly.store()),
            capacity: Arc::clone(self.assembly.capacity()),
            control: self.assembly.control_store(),
        }
    }
}

fn id(raw: &str) -> MemberId {
    MemberId::new(raw).unwrap()
}

fn put_request(key: &str, bytes: &[u8]) -> PutRequest {
    let mut request = PutRequest::new(ObjectKey::new(key).unwrap(), Bytes::copy_from_slice(bytes));
    request.condition = WriteCondition::CreateNew;
    request
}

fn config() -> Config {
    Config::default()
}

/// The pool-wide reserve the document states is a floor on every member's free
/// figure, so it has to reach the limits the arithmetic takes -- not sit in the
/// document as a knob nothing reads.
#[test]
fn the_pool_reserve_reaches_the_limits() {
    let mut document = document(Some(1 << 20));
    assert_eq!(super::limits_of(&document).reserve, 0, "no key, no floor");
    document.capacity.reserve = Some(ByteSize::from_bytes(4096));
    assert_eq!(super::limits_of(&document).reserve, 4096);
}

/// The document reaches the chunk store: the real fleet has both members, the
/// catalog is v3 with the chunk format stamp, its member rows match, and a put
/// through the store lands a chunk file and a piece on a member.
#[test]
fn a_pool_document_becomes_a_chunk_store_over_every_member() {
    let fixture = Fixture::new(Some(1_000));
    assert_eq!(fixture.assembly.store().fleet().members().len(), 2);
    assert_eq!(fixture.assembly.members().len(), 2);
    {
        let guard = fixture.assembly.catalog().lock().unwrap();
        assert_eq!(guard.schema_version(), 3);
        let state = guard.pool_state().unwrap();
        assert_eq!(state.name, "bulk");
        assert_eq!(
            state.format_version, 3,
            "a fresh chunk catalog is stamped at the chunk format"
        );
        assert_eq!(guard.members().unwrap().len(), 2);
    }

    fixture.put("s3drive/data/one", &[7u8; 400]);
    assert_eq!(fixture.read("s3drive/data/one"), vec![7u8; 400]);
    let guard = fixture.assembly.catalog().lock().unwrap();
    let files: i64 = guard
        .read_with(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM chunk_files WHERE state = 'live'",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(files, 1);
    let pieces: i64 = guard
        .read_with(|conn| conn.query_row("SELECT COUNT(*) FROM chunk_pieces", [], |row| row.get(0)))
        .unwrap();
    assert_eq!(pieces, 1, "one raw chunk, one piece");
    assert!(
        fixture.aws.object_count() + fixture.cold.object_count() >= 2,
        "the piece bytes and the control-plane records are on the members"
    );
}

/// The configured member prefix reaches the wire: two members on one bucket stay
/// in their own key spaces, the piece bytes and the control lock both land under
/// the member's prefix, and the store still answers with pool keys.
#[test]
fn a_member_prefix_reaches_every_member_key_and_the_control_pair() {
    let fixture = Fixture::with_document(
        document_with_prefixes(),
        MemberProfile::new("aws").domain("aws"),
        MemberProfile::new("cold").domain("cold"),
    );
    fixture.put("s3drive/data/one", &[7u8; 400]);
    assert_eq!(fixture.read("s3drive/data/one"), vec![7u8; 400]);

    for (name, member, prefix) in [
        ("aws", &fixture.aws, "data/aws/"),
        ("cold", &fixture.cold, "data/cold/"),
    ] {
        let keys: Vec<String> = member
            .calls()
            .into_iter()
            .filter_map(|call| call.key)
            .collect();
        assert!(
            keys.iter().all(|key| key.starts_with(prefix)),
            "{name}: every key is under {prefix}, got {keys:?}"
        );
        if name == "aws" {
            assert!(
                !keys.is_empty(),
                "the control member was asked for its control keys"
            );
        }
        assert!(
            keys.iter()
                .all(|key| !key.starts_with(".s3drive/") && !key.starts_with("s3drive/chunks/")),
            "{name}: nothing lands raw at the bucket root: {keys:?}"
        );
    }

    let (member_id, physical_key): (String, String) = {
        let guard = fixture.assembly.catalog().lock().unwrap();
        guard
            .read_with(|conn| {
                conn.query_row(
                    "SELECT member_id, physical_key FROM chunk_pieces LIMIT 1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
            })
            .unwrap()
    };
    let (member, prefix) = if member_id == "aws" {
        (&fixture.aws, "data/aws/")
    } else {
        (&fixture.cold, "data/cold/")
    };
    assert!(
        member.object(&format!("{prefix}{physical_key}")).is_some(),
        "piece {physical_key} of {member_id} lives under {prefix}"
    );

    // the control lock (written through control_store) is on the control
    // member under that member's prefix
    Fixture::runtime().block_on(async {
        fixture
            .assembly
            .control_store()
            .put(
                put_request(".s3drive/locks/exclusive.json", b"{}"),
                CancellationToken::new(),
            )
            .await
            .unwrap();
    });
    assert!(
        fixture
            .aws
            .object("data/aws/.s3drive/locks/exclusive.json")
            .is_some(),
        "control lock keys follow the control member's prefix"
    );
    assert!(
        fixture
            .aws
            .object(".s3drive/locks/exclusive.json")
            .is_none(),
        "and never land at the bucket root"
    );
}

/// Windows sees the allocated numbers: the pool total and free pass through the
/// default protection and the declared-domain guard, and no bucket is called
/// for a refresh.
#[test]
fn the_capacity_view_reports_allocation_numbers_not_raw_free() {
    let fixture = Fixture::new(Some(1_000));
    // single: allocation == raw total/free
    let view = fixture.assembly.capacity().view(NOW).unwrap();
    assert_eq!(view.totals.total, Some(2_000));
    assert_eq!(view.total_alloc, 2_000);
    assert_eq!(fixture.assembly.capacity().total(), 2_000);
    assert_eq!(view.declared_domains, 2);
    assert_eq!(view.protection, Protection::Single);

    // mirror-2 over two declared domains: usable free is half the raw free
    let mirrored = Fixture::with_document(
        document_with_chunks(Some(1_000), "protection = \"mirror-2\"\n"),
        MemberProfile::new("aws").domain("aws"),
        MemberProfile::new("cold").domain("cold"),
    );
    mirrored.put("s3drive/data/one", &[7u8; 400]);
    let view = mirrored.assembly.capacity().view(NOW).unwrap();
    assert_eq!(view.protection, Protection::Mirror2);
    assert_eq!(view.totals.total, Some(2_000));
    // mirror-2 writes two 400-byte pieces for the one chunk
    assert_eq!(view.totals.used, 800);
    assert_eq!(view.totals.free, 1_200);
    assert_eq!(view.total_alloc, 1_000, "2000 / 2");
    assert_eq!(view.free_alloc, 600, "1200 / 2");
    assert_eq!(mirrored.assembly.capacity().total(), 1_000);
    assert_eq!(mirrored.assembly.capacity().free(), 600);

    // ec-4-2 with only two declared domains is refused before the store exists:
    // the document asks for durability the pool cannot place
    let short_document = document_with_chunks(Some(1_000), "protection = \"ec-4-2\"\n");
    let dir = TestDir::new("cli-pool-chunk-short");
    let layout = Layout::under(dir.path());
    let mut short_adapters = FakeAdapters::new();
    short_adapters.add(
        "aws",
        Arc::new(FakeMember::new(MemberProfile::new("aws").domain("aws"))) as Arc<dyn ObjectStore>,
    );
    short_adapters.add(
        "cold",
        Arc::new(FakeMember::new(MemberProfile::new("cold").domain("cold")))
            as Arc<dyn ObjectStore>,
    );
    let refused = match super::open(
        "bulk",
        &short_document,
        &Config::default(),
        &layout,
        NOW,
        &short_adapters,
    ) {
        Err(error) => error.to_string(),
        Ok(_) => panic!("ec-4-2 over two declared domains must not assemble"),
    };
    assert!(
        refused.contains("domain") && refused.contains("pool.chunks.protection"),
        "the refusal names the key and the domains: {refused}"
    );

    // and the allocation arithmetic itself promises nothing for a protection
    // the declared domains fall short of
    let pool = document(Some(1_000)).to_pool().unwrap();
    let catalog = Arc::new(std::sync::Mutex::new(
        PoolCatalog::open_in_memory(
            PoolMeta {
                name: "bulk".to_owned(),
                format_version: 3,
            },
            NOW,
        )
        .unwrap(),
    ));
    let capacity = Capacity::new(
        catalog,
        &pool,
        super::limits_of(&short_document),
        Protection::Ec42,
    );
    let view = capacity.view(NOW).unwrap();
    assert_eq!(view.protection, Protection::Ec42);
    assert_eq!(view.declared_domains, 2);
    assert_eq!(view.total_alloc, 0);
    assert_eq!(view.free_alloc, 0);
}

/// `[pool.chunks]` protection and rules land on the assembled pool, the store's
/// policy and the placement vocabulary in the same values.
#[test]
fn chunk_protection_rules_reach_the_pool_and_the_store_policy() {
    let document = document_with_chunks(
        Some(1_000),
        "protection = \"mirror-2\"\n\n[[chunks.rules]]\npath = \"media/\"\nprotection = \"single\"\n",
    );
    let policy = s3drive_chunk::ChunkPolicy::from_section(&document.chunks);
    let pool = document.to_pool().unwrap();
    assert_eq!(pool.protection.protection, Protection::Mirror2);
    assert_eq!(pool.protection.rules.len(), 1);
    assert_eq!(policy.protection, Protection::Mirror2);
    assert_eq!(policy.rules.len(), 1);
    for path in ["media/clip.mkv", "docs/a.txt"] {
        assert_eq!(
            pool.resolve_protection(Some(path)),
            policy.protection_for(Some(path)),
            "{path}: the pool and the chunk policy disagree"
        );
    }
    assert_eq!(
        pool.resolve_protection(Some("media/clip.mkv")),
        Protection::Single
    );
    assert_eq!(
        pool.resolve_protection(Some("docs/a.txt")),
        Protection::Mirror2
    );

    let fixture = Fixture::with_document(
        document,
        MemberProfile::new("aws").domain("aws"),
        MemberProfile::new("cold").domain("cold"),
    );
    assert_eq!(
        fixture.assembly.pool().resolve_protection(Some("media/a")),
        Protection::Single
    );
    assert_eq!(
        fixture
            .assembly
            .store()
            .policy()
            .protection_for(Some("media/a")),
        Protection::Single
    );
    assert_eq!(
        fixture
            .assembly
            .store()
            .policy()
            .protection_for(Some("docs/b")),
        Protection::Mirror2
    );
}

/// A pool that states no total shows `0` free and says why, once, at mount; the
/// notice also names the protection and the declared domain count.
#[test]
fn a_pool_without_a_total_states_zero_free_and_warns() {
    let fixture = Fixture::new(None);
    assert_eq!(
        fixture.assembly.capacity().total(),
        0,
        "no total was stated"
    );
    assert_eq!(
        fixture.assembly.capacity().free(),
        0,
        "no total means no promise"
    );

    let notices = pool_notices("bulk", fixture.assembly.capacity(), false, NOW).unwrap();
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
    assert!(
        text.contains("declared failure domain(s)"),
        "the notice names the domain count: {text}"
    );
    assert!(
        text.contains("single protection"),
        "the notice names the default protection: {text}"
    );
}

/// A member the document points at a key file that is not there is refused by
/// name and with the path: signing as somebody else is a data-loss bug, so this
/// never falls back to whatever the SDK chain finds.
#[test]
fn a_member_whose_sealed_keys_are_missing_is_refused_by_name() {
    let dir = TestDir::new("cli-pool-chunk-keys");
    let mut document = document(Some(1_000));
    let missing = dir.join("credentials/aws.dpapi");
    document.members[0].credentials_file = Some(missing.clone());
    let pool = document.to_pool().unwrap();

    let error = match super::members(&document, &pool, &config(), dir.path(), &Providers) {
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

/// Missing sealed credentials on the control member is a typed refusal with the
/// remedy, never a fallback to an unsigned control plane.
#[test]
fn missing_control_credentials_is_a_typed_refusal_with_remedy() {
    let document = document(Some(1_000));
    let pool = document.to_pool().unwrap();
    let dir = TestDir::new("cli-pool-chunk-nocreds");
    let layout = Layout::under(dir.path());
    let mut adapters = FakeAdapters::new();
    adapters.add(
        "aws",
        Arc::new(FakeMember::new(MemberProfile::new("aws"))) as Arc<dyn ObjectStore>,
    );
    adapters.add(
        "cold",
        Arc::new(FakeMember::new(MemberProfile::new("cold"))) as Arc<dyn ObjectStore>,
    );

    // the control member signs with the SDK chain: no sealed secret exists
    adapters.secret = Ok(None);
    let error = match super::fleet(&document, &config(), &layout, &adapters) {
        Err(error) => error,
        Ok(_) => panic!("a control member without sealed credentials must be refused"),
    };
    let AssemblyError::Refused(text) = error else {
        panic!("expected a typed refusal, got {error:?}");
    };
    assert!(text.contains("control chain key"), "{text}");
    assert!(text.contains("use_installer_credentials"), "{text}");
    assert!(text.contains("--write-config"), "{text}");
    assert_eq!(pool.metadata.control_member, id("aws"));

    // a key file that exists and will not open is the same refusal
    adapters.secret = Err("pool member \"aws\" reads its keys from C:/gone.dpapi".to_owned());
    let error = super::fleet(&document, &config(), &layout, &adapters)
        .err()
        .expect("a refused chain secret refuses the fleet");
    assert!(matches!(error, AssemblyError::Refused(_)));
    assert!(error.to_string().contains("C:/gone.dpapi"), "{error}");
}

/// A control adapter that does not confirm conditional writes is refused before
/// the store is built: the control plane's heads need CreateNew/If-Match.
#[test]
fn a_control_member_without_confirmed_conditional_writes_is_refused() {
    let document = document(Some(1_000));
    let pool = document.to_pool().unwrap();
    let dir = TestDir::new("cli-pool-chunk-nocond");
    let layout = Layout::under(dir.path());
    let mut adapters = FakeAdapters::new();
    adapters.add(
        "aws",
        Arc::new(FakeMember::new(
            MemberProfile::new("aws").conditional_writes(false),
        )) as Arc<dyn ObjectStore>,
    );
    adapters.add(
        "cold",
        Arc::new(FakeMember::new(MemberProfile::new("cold"))) as Arc<dyn ObjectStore>,
    );
    let error = super::fleet(&document, &config(), &layout, &adapters)
        .err()
        .expect("a control member with no confirmed condition is refused");
    let AssemblyError::Refused(text) = error else {
        panic!("expected a typed refusal");
    };
    assert!(text.contains("conditional_writes"), "{text}");
    assert_eq!(pool.metadata.control_member, id("aws"));
}

/// A v2 (whole-object) catalog is refused with the migrate hint; a v1 one says
/// how to get a v2 backup first. Neither is silently upgraded.
#[test]
fn a_v2_catalog_is_refused_with_the_migrate_hint() {
    for (version, expected) in [(2, "schema v2"), (1, "schema v1")] {
        let dir = TestDir::new("cli-pool-chunk-v2");
        let path = dir.join("pools/bulk/catalog.db");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.pragma_update(None, "user_version", version).unwrap();
        drop(conn);

        let error = match open_catalog(&path, "bulk", NOW) {
            Err(error) => error,
            Ok(_) => panic!("a v{version} catalog must be refused"),
        };
        assert!(matches!(error, AssemblyError::Refused(_)));
        let text = error.to_string();
        assert!(text.contains(expected), "{text}");
        assert!(text.contains("s3drive pool migrate bulk"), "{text}");
        if version == 1 {
            assert!(text.contains("0.1.0"), "{text}");
        }
    }
}

/// A catalog that will not open is exit 4 with the path in the message: the
/// mount stops there, because a pool with no catalog addresses nothing.
#[test]
fn a_catalog_that_will_not_open_is_an_exit_four_failure() {
    let dir = TestDir::new("cli-pool-chunk-badcatalog");
    let path = dir.join("pools/bulk/catalog.db");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, b"this is not a sqlite file").unwrap();

    let error = open_catalog(&path, "bulk", NOW).unwrap_err();
    let text = error.to_string();
    assert!(text.contains(&path.display().to_string()), "{text}");
    assert!(text.contains("could not be opened"), "{text}");

    let layout = Layout::under(dir.path());
    let document = document(Some(1_000));
    let error = Prepared::new(
        "bulk",
        &document,
        &config(),
        &layout,
        false,
        NOW,
        Path::new("unused.toml"),
    )
    .err()
    .expect("a broken catalog refuses the mount");
    assert_eq!(error.exit_code(), crate::EXIT_INCOMPLETE_STEPS);
}

/// `--readonly` settles nothing, so a catalog an earlier process left
/// half-written (a stale chunk transaction or an open upload) is refused by
/// count instead of being mounted over.
#[test]
fn a_read_only_mount_refuses_a_catalog_with_unsettled_chunk_work() {
    let fixture = Fixture::new(Some(1_000));
    fixture.insert_stale_prepare_txn();
    assert_eq!(open_intents(&fixture.catalog_path).unwrap(), 1);

    let layout = Layout::under(fixture.dir.path());
    let error = Prepared::new(
        "bulk",
        &fixture.document,
        &fixture.config,
        &layout,
        true,
        NOW,
        std::path::Path::new("unused.toml"),
    )
    .err()
    .expect("a read-only mount over open chunk work is refused");
    let text = error.to_string();
    assert!(text.contains("1 unfinished operation"), "{text}");
    assert!(text.contains("--readonly"), "{text}");
    assert_eq!(error.exit_code(), crate::EXIT_INCOMPLETE_STEPS);
}

/// A read-only mount brings nothing up: the mount path turns `--readonly` into
/// "settle nothing" and takes no lock.
#[test]
fn a_read_only_mount_settles_nothing() {
    let fixture = Fixture::new(Some(1_000));
    fixture.insert_stale_prepare_txn();
    assert_eq!(open_intents(&fixture.catalog_path).unwrap(), 1);
    assert!(!Recovery::Off.settles());
}

/// The pool lock is taken on the pinned control member's adapter, refused while
/// held, and released under its etag; the other member never sees the lock key.
#[test]
fn the_pool_lock_lives_on_the_control_adapter_and_is_given_back() {
    let fixture = Fixture::new(Some(1_000));
    let volume = Volume::Pool(PoolVolume {
        shape: fixture.document.shape(),
        paths: Arc::clone(fixture.assembly.paths()),
        readonly: false,
    });
    let stores = fixture.stores();
    let runtime = Fixture::runtime();

    let taken = runtime
        .block_on(take_lock(&volume, "bulk", &stores))
        .unwrap()
        .expect("an exclusive pool takes its lock");
    let key = ".s3drive/locks/exclusive.json";
    assert!(
        fixture.aws.object(key).is_some(),
        "lock is on the control member"
    );
    assert!(
        fixture.cold.object(key).is_none(),
        "no data member sees the lock key"
    );

    let refused = runtime
        .block_on(take_lock(&volume, "bulk", &stores))
        .unwrap_err();
    assert!(refused.to_string().contains("already locked"), "{refused}");
    assert_eq!(refused.exit_code(), crate::EXIT_INCOMPLETE_STEPS);

    let note = runtime.block_on(crate::exclusive::give_back(Some(taken)));
    assert!(note.is_none(), "the lock came off cleanly: {note:?}");
    assert!(
        fixture.aws.object(key).is_none(),
        "the lock object is removed on release"
    );
    // and a second mount can take it again
    let again = runtime
        .block_on(take_lock(&volume, "bulk", &stores))
        .unwrap()
        .expect("the namespace is free again");
    assert!(
        runtime
            .block_on(crate::exclusive::give_back(Some(again)))
            .is_none()
    );
}

/// A read-only pool takes no lock and touches no control object.
#[test]
fn a_read_only_pool_takes_no_lock() {
    let fixture = Fixture::new(Some(1_000));
    let volume = Volume::Pool(PoolVolume {
        shape: fixture.document.shape(),
        paths: Arc::clone(fixture.assembly.paths()),
        readonly: true,
    });
    let stores = fixture.stores();
    let taken = Fixture::runtime()
        .block_on(take_lock(&volume, "bulk", &stores))
        .unwrap();
    assert!(taken.is_none());
    assert!(
        fixture
            .aws
            .object(".s3drive/locks/exclusive.json")
            .is_none()
    );
}

/// Chunk recovery runs before the fs journal: a stale prepare transaction is
/// rolled back and reported, and the pass is idempotent.
#[test]
fn pool_recovery_settles_the_chunk_journal_and_is_idempotent() {
    let fixture = Fixture::new(Some(1_000));
    fixture.insert_stale_prepare_txn();
    assert_eq!(open_intents(&fixture.catalog_path).unwrap(), 1);

    let runtime = Fixture::runtime();
    let token = CancellationToken::new();
    let report = runtime
        .block_on(pool_settle(
            fixture.assembly.store(),
            crate::pool::now_ms(),
            false,
            &token,
        ))
        .unwrap();
    assert!(report.contains("pool chunk recovery:"), "{report}");
    assert!(report.contains("1 transaction(s) seen"), "{report}");
    assert!(report.contains("1 rolled back"), "{report}");
    assert_eq!(
        fixture.txn_state("01900000-0000-7000-8000-000000000001"),
        "aborted"
    );
    assert_eq!(open_intents(&fixture.catalog_path).unwrap(), 0);

    // a second pass sees nothing left to settle
    let again = runtime
        .block_on(pool_settle(
            fixture.assembly.store(),
            crate::pool::now_ms(),
            false,
            &token,
        ))
        .unwrap();
    assert!(again.contains("0 transaction(s) seen"), "{again}");
}

/// `--sweep` explicitly clears stale chunk uploads and their spool; recovery
/// also clears them, so the flag is a report of what was removed rather than a
/// second behaviour.
#[test]
fn pool_sweep_clears_stale_chunk_uploads_and_spool() {
    let fixture = Fixture::new(Some(1_000));
    let upload_id = fixture.leave_stale_upload();
    assert_eq!(open_intents(&fixture.catalog_path).unwrap(), 2);

    let runtime = Fixture::runtime();
    let token = CancellationToken::new();
    let report = runtime
        .block_on(pool_settle(
            fixture.assembly.store(),
            crate::pool::now_ms(),
            true,
            &token,
        ))
        .unwrap();
    assert!(report.contains("stale upload sweep:"), "{report}");
    assert!(report.contains("1 aborted"), "{report}");
    assert_eq!(open_intents(&fixture.catalog_path).unwrap(), 0);
    let guard = fixture.assembly.catalog().lock().unwrap();
    let state: String = guard
        .read_with(|conn| {
            conn.query_row(
                "SELECT state FROM chunk_uploads WHERE upload_id = ?1",
                rusqlite::params![upload_id],
                |row| row.get(0),
            )
        })
        .unwrap_or_else(|_| "gone".to_owned());
    assert!(
        state == "gone" || state == "aborted",
        "the stale upload is gone or aborted: {state}"
    );
}

/// Close writes the signed chunk catalog snapshot and reports no journal behind;
/// a fresh store over the same catalog opens cleanly.
#[test]
fn close_writes_the_signed_catalog_snapshot() {
    let fixture = Fixture::new(Some(1_000));
    fixture.put("s3drive/data/one", b"hello");
    let runtime = Fixture::runtime();
    runtime
        .block_on(
            fixture
                .assembly
                .store()
                .close(NOW, CancellationToken::new()),
        )
        .unwrap();
    assert_eq!(fixture.assembly.store().journal_behind(), 0);
    assert!(
        fixture
            .aws
            .object(".s3drive/chunks/catalog/snapshot.json")
            .is_some(),
        "the signed catalog snapshot is on the control member"
    );

    // reopening the same catalog and fleet builds a fresh store
    let layout = Layout::under(fixture.dir.path());
    let reopened = super::open(
        "bulk",
        &fixture.document,
        &fixture.config,
        &layout,
        NOW + 1,
        fixture.adapters.as_ref(),
    )
    .unwrap();
    assert_eq!(
        reopened.store().fleet().members().len(),
        2,
        "the catalog opens again over the same fleet"
    );
}

/// The pool's file tree never lives under the prefix the pool reserves for
/// control objects.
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
    document.capacity.allow_overcommit = true;
    document.validate().unwrap();
    let pool = document.to_pool().unwrap();
    let catalog = Arc::new(std::sync::Mutex::new(
        PoolCatalog::open_in_memory(
            PoolMeta {
                name: "bulk".to_owned(),
                format_version: 3,
            },
            NOW,
        )
        .unwrap(),
    ));
    let capacity = Capacity::new(
        Arc::clone(&catalog),
        &pool,
        super::limits_of(&document),
        Protection::Single,
    );
    let view = capacity.view(NOW).unwrap();
    assert_eq!(view.totals.total, Some(700), "the claim is the total");
    assert_eq!(capacity.total(), 700);
    assert_eq!(view.total_alloc, 700, "single protection: usable == raw");
    // `free` is 0 here because this catalog has no members registered
    assert_eq!(view.totals.free, 0);
}

/// `[pool.chunks] max_manifest_bytes` reaches the control plane's own cap: the
/// plane the store publishes through reads and decodes manifests under the
/// configured limit, not a hard-coded 64 MiB.
#[test]
fn the_configured_manifest_cap_reaches_the_control_plane() {
    let default = Fixture::new(Some(1_000));
    assert_eq!(
        default.assembly.store().plane().max_manifest_bytes(),
        64 << 20,
        "the default stays 64 MiB"
    );
    let raised = Fixture::with_document(
        document_with_chunks(Some(1_000), "max_manifest_bytes = \"128MiB\"\n"),
        MemberProfile::new("aws").domain("aws"),
        MemberProfile::new("cold").domain("cold"),
    );
    assert_eq!(
        raised.assembly.store().plane().max_manifest_bytes(),
        128 << 20,
        "the configured 128 MiB cap is what publish and the plane accept"
    );
}

/// Same document, same catalog, same fleet: the store a `pool` verb opens is the
/// one a mount puts a volume on.
#[test]
fn the_assembly_is_the_one_door_for_a_pool_verb_and_a_mount() {
    let fixture = Fixture::new(Some(1_000));
    let layout = Layout::under(fixture.dir.path());
    let again = super::open(
        "bulk",
        &fixture.document,
        &fixture.config,
        &layout,
        NOW + 5,
        fixture.adapters.as_ref(),
    )
    .unwrap();
    // both assemblies see the same catalog file and the same fleet policy
    assert!(layout.pool_catalog("bulk").is_file());
    assert_eq!(again.store().policy().chunk_size, 16 << 20);
    assert_eq!(
        again.catalog().lock().unwrap().pool_state().unwrap().name,
        "bulk"
    );
    assert_eq!(again.pool().id.as_str(), "bulk");
    assert_eq!(
        again.limits(),
        fixture.assembly.limits(),
        "the verb and the mount compute the same admission budget"
    );
}

/// `DocumentReloader` reads an edited document into the fleet's own shape and
/// says nothing changed when the text did not move.
#[test]
fn the_document_reloader_reads_an_edited_document() {
    let dir = TestDir::new("cli-pool-chunk-reload");
    let config_path = dir.join("config.toml");
    let initial = toml::to_string(&{
        let mut wrapper = toml::map::Map::new();
        wrapper.insert(
            "pool".to_owned(),
            toml::Value::try_from(document(Some(1_000))).unwrap(),
        );
        wrapper
    })
    .unwrap();
    // the toml wrapper renders a `[pool]` table; write the document with the
    // pool table header
    std::fs::write(&config_path, &initial).unwrap();
    let config = Config::from_toml_str(&initial).unwrap();
    let pool_document = config.pool.clone().unwrap();
    let layout = Layout::under(dir.path());
    let mut adapters = FakeAdapters::new();
    adapters.add(
        "aws",
        Arc::new(FakeMember::new(MemberProfile::new("aws"))) as Arc<dyn ObjectStore>,
    );
    adapters.add(
        "cold",
        Arc::new(FakeMember::new(MemberProfile::new("cold"))) as Arc<dyn ObjectStore>,
    );
    let adapters = Arc::new(adapters);
    let reloader = DocumentReloader::new(
        config_path.clone(),
        "bulk",
        layout.clone(),
        adapters.clone(),
    );
    assert!(
        reloader.reload().unwrap().is_none(),
        "an unchanged document is a no-op"
    );

    let edited = initial.replace("capacity_limit = \"1000B\"", "capacity_limit = \"2000B\"");
    assert_ne!(edited, initial);
    std::fs::write(&config_path, &edited).unwrap();
    let document = reloader
        .reload()
        .unwrap()
        .expect("an edited document is a candidate");
    assert_eq!(document.members.len(), 2);
    assert_eq!(
        document.pool.member(&id("aws")).unwrap().capacity_limit,
        Some(2_000),
        "the reload reads the edited document, got {:?}",
        pool_document.capacity
    );
    // the reloader built adapters through the same seam
    assert_eq!(adapters.by_id.len(), 2);
}
