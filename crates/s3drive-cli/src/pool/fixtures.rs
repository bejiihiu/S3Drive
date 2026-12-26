//! Fixtures for the `pool` verbs: a scratch document and data directory, a
//! real chunk catalog over a fake member fleet, and files written through the
//! real chunk store.
//!
//! No mount, no network, no sealed keys: a fake adapter supplies the member
//! stores and the control chain secret, so every assembled path is the
//! production one with only the transports replaced.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use s3drive_config::pool::PoolMember as MemberEntry;
use s3drive_config::{Config, PoolConfig};
use s3drive_core::{ObjectKey, WriteCondition};
use s3drive_fault_tests::fleet::{FakeMember, MemberProfile};
use s3drive_storage::{ObjectStore, PutRequest};
use s3drive_testkit::TestDir;
use tokio_util::sync::CancellationToken;

use crate::engine::Layout;
use crate::engine::pool::{Adapters, Assembly};
use crate::error::CliError;
use crate::pool::Context;
use crate::pool::command::NewMember;

pub(crate) const NOW: u64 = 1_700_000_000_000;
pub(crate) const GIB: u64 = 1 << 30;

/// A scratch document plus a scratch data directory, both under one guard.
pub(crate) struct Fixture {
    pub(super) dir: TestDir,
}

impl Fixture {
    pub(crate) fn new(tag: &str) -> Self {
        Self {
            dir: TestDir::new(&format!("cli-pool-{tag}")),
        }
    }

    /// Write the document and answer with a context for it.
    pub(crate) fn document(&self, text: &str) -> Context {
        let path = self.dir.join("config.toml");
        std::fs::write(&path, text).unwrap();
        self.context()
    }

    pub(crate) fn context(&self) -> Context {
        Context {
            config_path: self.dir.join("config.toml"),
            data_dir: self.dir.join("data"),
            now_ms: NOW,
        }
    }

    pub(crate) fn text(&self) -> String {
        std::fs::read_to_string(self.dir.join("config.toml")).unwrap()
    }
}

/// The document every read verb is run against: two members in two derived
/// failure domains, no sealed keys (the tests use fake adapters).
pub(crate) fn pool_document() -> String {
    "\
# my own machine
[global]
log_level = \"info\"

[mounts.work]
endpoint = \"https://s3.example.com\"
bucket = \"assets\"
drive_letter = \"W:\"
namespace = \"native\"

# the pool this machine federates
[pool]
name = \"prod\"
drive_letter = \"S:\"
consistency = \"exclusive\"
capacity = { mode = \"quota\" }

[pool.metadata]
member = \"aws\"

[[pool.members]]
id = \"aws\"
provider = \"s3\"
endpoint = \"https://aws.example.com\"
bucket = \"aws-bucket\"
capacity_limit = \"100GiB\"
use_installer_credentials = false
cost = { storage_per_gib_month = 0.023, currency = \"USD\" }

[pool.members.capabilities]
conditional_writes = \"confirmed\"

[[pool.members]]
id = \"r2\"
provider = \"r2\"
endpoint = \"https://r2.example.com\"
bucket = \"r2-bucket\"
capacity_limit = \"100GiB\"
use_installer_credentials = false
cost = { storage_per_gib_month = 0.015, currency = \"USD\" }

[pool.members.capabilities]
conditional_writes = \"confirmed\"
"
    .to_owned()
}

/// The same document with a `[pool.chunks]` section.
pub(crate) fn chunk_document(protection: &str, chunk_size: &str) -> String {
    pool_document().replace(
        "[pool.metadata]",
        &format!(
            "[pool.chunks]\nprotection = \"{protection}\"\nchunk_size = \"{chunk_size}\"\ndedup \
             = \"off\"\n\n[pool.metadata]"
        ),
    )
}

pub(crate) const EMPTY_DOCUMENT: &str = "\
# the machine's own document
[global]
log_level = \"info\"

# where the working bucket was mounted
[mounts.work]
endpoint = \"https://s3.example.com\"
bucket = \"assets\"
drive_letter = \"W:\"
namespace = \"native\"
";

/// Member adapters and the control chain secret, looked up by id.
pub(crate) struct FakeAdapters {
    by_id: BTreeMap<String, Arc<dyn ObjectStore>>,
    secret: Option<Vec<u8>>,
}

impl FakeAdapters {
    fn new(secret: Option<Vec<u8>>) -> Self {
        Self {
            by_id: BTreeMap::new(),
            secret,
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
        Ok(self.secret.clone())
    }
}

/// One assembled pool world: document, fake members, chunk store and catalog.
#[allow(dead_code)]
pub(crate) struct World {
    pub(crate) context: Context,
    pub(crate) config: Config,
    pub(crate) document: PoolConfig,
    pub(crate) members: BTreeMap<String, Arc<FakeMember>>,
    pub(crate) adapters: Arc<FakeAdapters>,
    pub(crate) assembly: Option<Assembly>,
    /// Last field on purpose: the catalog connection drops before the
    /// directory can be removed on Windows.
    dir: Option<TestDir>,
}

#[allow(dead_code)]
impl World {
    /// A fresh world in its own directory, with `files` written through the
    /// chunk store.
    pub(crate) fn new(tag: &str, document: &str, files: &[(&str, usize)]) -> Self {
        let dir = TestDir::new(&format!("cli-pool-chunk-{tag}"));
        let context = Context {
            config_path: dir.join("config.toml"),
            data_dir: dir.join("data"),
            now_ms: NOW,
        };
        std::fs::write(&context.config_path, document).unwrap();
        let world = Self::build(context, document, files);
        Self {
            dir: Some(dir),
            ..world
        }
    }

    fn build(context: Context, document_text: &str, files: &[(&str, usize)]) -> Self {
        let config = Config::from_toml_str(document_text).unwrap();
        let document = config.pool.clone().unwrap();
        let mut members = BTreeMap::new();
        let adapters = {
            let mut adapters = FakeAdapters::new(Some(b"test-control-secret".to_vec()));
            for entry in &document.members {
                let fake = Arc::new(FakeMember::new(
                    MemberProfile::new(&entry.id).domain(&entry.id),
                ));
                adapters.add(&entry.id, Arc::clone(&fake) as Arc<dyn ObjectStore>);
                members.insert(entry.id.clone(), fake);
            }
            Arc::new(adapters)
        };
        let layout = Layout::under(context.data_dir.clone());
        let assembly = crate::engine::pool::open(
            &document.name,
            &document,
            &config,
            &layout,
            context.now_ms,
            adapters.as_ref(),
        )
        .map_err(|error| panic!("world assembly refused: {error}"))
        .unwrap();
        let world = Self {
            context,
            config,
            document,
            members,
            adapters,
            assembly: Some(assembly),
            dir: None,
        };
        for (key, size) in files {
            world.put(key, &vec![7u8; *size]);
        }
        world
    }

    pub(crate) fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Runtime::new().unwrap()
    }

    pub(crate) fn store(&self) -> &Arc<s3drive_chunk::ChunkStore> {
        self.assembly
            .as_ref()
            .expect("assembly is still open")
            .store()
    }

    pub(crate) fn put(&self, key: &str, bytes: &[u8]) {
        let mut request =
            PutRequest::new(ObjectKey::new(key).unwrap(), Bytes::copy_from_slice(bytes));
        request.condition = WriteCondition::CreateNew;
        Self::runtime().block_on(async {
            self.store()
                .put(request, CancellationToken::new())
                .await
                .unwrap();
        });
    }

    pub(crate) fn read(&self, key: &str) -> Vec<u8> {
        Self::runtime()
            .block_on(async {
                self.store()
                    .get_range(
                        s3drive_storage::GetRangeRequest::new(
                            ObjectKey::new(key).unwrap(),
                            s3drive_core::ByteRange::open_ended(0),
                        ),
                        CancellationToken::new(),
                    )
                    .await
                    .unwrap()
            })
            .data
            .to_vec()
    }

    pub(crate) fn fake(&self, member: &str) -> &FakeMember {
        self.members
            .get(member)
            .unwrap_or_else(|| panic!("the world has no member {member}"))
            .as_ref()
    }

    pub(crate) fn control_member(&self) -> &str {
        self.document.metadata.member.as_str()
    }

    /// Close the store (signed catalog snapshot) and drop the assembly, so the
    /// catalog file is free for a restore or a rename.
    pub(crate) fn close_and_drop(&mut self) {
        if let Some(assembly) = self.assembly.take() {
            Self::runtime()
                .block_on(assembly.store().close(NOW, CancellationToken::new()))
                .unwrap();
            drop(assembly);
        }
    }

    /// The catalog file path for the pool.
    pub(crate) fn catalog_path(&self) -> std::path::PathBuf {
        self.context.catalog_path(&self.document.name)
    }
}

/// Seed a chunk catalog for `context` (the edit tests have their own fixture
/// document and context): a mirror-2 pool with one 1 MiB file so both members
/// hold a piece.
pub(crate) fn seed_chunk_catalog(context: &Context) {
    let text = chunk_document("mirror-2", "4MiB");
    let config = Config::from_toml_str(&text).unwrap();
    let document = config.pool.clone().unwrap();
    let mut adapters = FakeAdapters::new(Some(b"test-control-secret".to_vec()));
    for entry in &document.members {
        let fake = Arc::new(FakeMember::new(
            MemberProfile::new(&entry.id).domain(&entry.id),
        ));
        adapters.add(&entry.id, Arc::clone(&fake) as Arc<dyn ObjectStore>);
    }
    let layout = Layout::under(context.data_dir.clone());
    let assembly = crate::engine::pool::open(
        &document.name,
        &document,
        &config,
        &layout,
        context.now_ms,
        &adapters,
    )
    .map_err(|error| panic!("seed assembly refused: {error}"))
    .unwrap();
    let bytes = vec![7u8; 1 << 20];
    let mut request = PutRequest::new(
        ObjectKey::new("s3drive/data/a").unwrap(),
        Bytes::from(bytes),
    );
    request.condition = WriteCondition::CreateNew;
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        assembly
            .store()
            .put(request, CancellationToken::new())
            .await
            .unwrap();
    });
    drop(assembly);
}

pub(crate) fn adapters_without_secret(document_text: &str) -> Arc<FakeAdapters> {
    let config = Config::from_toml_str(document_text).unwrap();
    let document = config.pool.clone().unwrap();
    let mut adapters = FakeAdapters::new(None);
    for entry in &document.members {
        let fake = Arc::new(FakeMember::new(
            MemberProfile::new(&entry.id).domain(&entry.id),
        ));
        adapters.add(&entry.id, Arc::clone(&fake) as Arc<dyn ObjectStore>);
    }
    Arc::new(adapters)
}

/// One member as the command line would describe it, with the control member's
/// statement about conditional writes already made.
pub(crate) fn new_member(id: &str) -> NewMember {
    NewMember {
        id: id.to_owned(),
        provider: if id == "r2" { "r2" } else { "s3" }.to_owned(),
        endpoint: format!("https://{id}.example.com"),
        bucket: format!("{id}-bucket"),
        prefix: String::new(),
        region: "auto".to_owned(),
        mode: "managed".to_owned(),
        capacity_limit: Some("100GiB".to_owned()),
        weight: 1,
        failure_domain: None,
        allow_insecure: false,
        allow_private_addresses: false,
        conditional_writes: "confirmed".to_owned(),
        conditional_delete: "unknown".to_owned(),
    }
}
