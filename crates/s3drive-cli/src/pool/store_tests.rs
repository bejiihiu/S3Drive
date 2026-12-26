//! The store verbs over a fake fleet: no network, no mount, a real sqlite
//! catalog.
//!
//! The fleet is `s3drive-fault-tests`' own multi-member fake, which is the crate
//! that already knows how to be a bucket: conditional writes that are honoured or
//! ignored, a multipart lifecycle, a listing, and a per-member call log. Using it
//! here is the point — a rebalance, a repair, a drain and an import all get
//! exercised against a member that answers like a provider, not against a mock that
//! agrees with the code under test.
//!
//! The catalog is a real file in a `TestDir`, seeded through the catalog's own
//! `commit_put`, so the rows are the rows a mount would write.

#![allow(clippy::unwrap_used, clippy::expect_used)]

#[path = "store_tests/lifecycle.rs"]
mod lifecycle_tests;
// one file per verb group: the harness above is shared, the cases are not
#[path = "store_tests/move.rs"]
mod move_tests;
#[path = "store_tests/restore.rs"]
mod restore_tests;

use std::collections::BTreeMap;
use std::sync::Arc;

use s3drive_catalog::federation::objects::{CommittedLocation, CommittedPut, commit_put};
use s3drive_catalog::federation::{
    LocationRole, LocationState, ObjectOrigin, PoolCatalog, PoolMeta,
};
use s3drive_config::Config;
use s3drive_core::ChecksumAlgorithm;
use s3drive_fault_tests::fleet::{Fleet, MemberProfile, gib};
use s3drive_metadata::{MetadataDb, NamespaceStore};
use s3drive_namespace::{EntryKind, NamespaceMode, Revision};
use s3drive_storage::ObjectStore;

use super::command::{ImportArgs, PoolCommand, RebuildIndexArgs, VerifyArgs};
use super::store::Adapters;
use super::{Context, Report, run_report_with};
use crate::error::CliError;

/// The instant every fixture stamps its rows with.
pub(super) const NOW: u64 = 1_700_000_000_000;

// ---------------------------------------------------------------------------
// the world: a document, a fleet, and a catalog file
// ---------------------------------------------------------------------------

/// Two members in two failure domains, both able to take a conditional write.
///
/// Only `aws` confirms SHA-256, so a move in this world verifies by reading the copy
/// back — the mode the store derives when the members disagree.
fn profiles() -> Vec<MemberProfile> {
    vec![
        MemberProfile::new("aws")
            .domain("aws-production")
            .conditional_writes(true)
            .multipart(true)
            .copy(true)
            .checksums(vec![ChecksumAlgorithm::Sha256])
            .capacity_bytes(gib(500)),
        MemberProfile::new("r2")
            .domain("cloudflare-account")
            .conditional_writes(true)
            .multipart(true)
            .copy(true)
            .capacity_bytes(gib(1_000)),
    ]
}

const DOCUMENT: &str = "\
[global]
log_level = \"info\"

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

[pool.members.capabilities]
conditional_writes = \"confirmed\"
multipart = \"confirmed\"

[[pool.members]]
id = \"r2\"
provider = \"r2\"
endpoint = \"https://r2.example.com\"
bucket = \"r2-bucket\"
prefix = \"cold\"
capacity_limit = \"100GiB\"
mode = \"managed\"
use_installer_credentials = false

[pool.members.capabilities]
conditional_writes = \"confirmed\"
multipart = \"confirmed\"
";

pub(super) struct World {
    pub(super) dir: s3drive_testkit::TestDir,
    pub(super) fleet: Arc<Fleet>,
}

/// The same pool, with the control member signing through its sealed key file so
/// the writer derives a chain key and the control area exists.
const CONTROL_DOCUMENT: &str = "\
[global]
log_level = \"info\"

[pool]
name = \"prod\"
drive_letter = \"S:\"
consistency = \"exclusive\"
capacity = { mode = \"quota\" }

[pool.metadata]
member = \"aws\"

[pool.replication]
default_copies = 2

[[pool.members]]
id = \"aws\"
provider = \"s3\"
endpoint = \"https://aws.example.com\"
bucket = \"aws-bucket\"
capacity_limit = \"100GiB\"
use_installer_credentials = true

[pool.members.capabilities]
conditional_writes = \"confirmed\"
multipart = \"confirmed\"

[[pool.members]]
id = \"r2\"
provider = \"r2\"
endpoint = \"https://r2.example.com\"
bucket = \"r2-bucket\"
prefix = \"cold\"
capacity_limit = \"100GiB\"
mode = \"managed\"
use_installer_credentials = false

[pool.members.capabilities]
conditional_writes = \"confirmed\"
multipart = \"confirmed\"
";

/// The secret behind [`CONTROL_DOCUMENT`]'s sealed key file.
pub(super) const CONTROL_SECRET: &str = "s3cr3t-with/slash+==";

impl World {
    pub(super) fn new(tag: &str) -> Self {
        let dir = s3drive_testkit::TestDir::new(&format!("cli-pool-store-{tag}"));
        let fleet = Arc::new(Fleet::builder(7).extend(profiles()).build());
        std::fs::write(dir.join("config.toml"), DOCUMENT).unwrap();
        let world = Self { dir, fleet };
        world.catalog();
        world
    }

    /// A world whose control area is live: the aws member's sealed key file is on
    /// disk, so the writer's chain key and a restore's chain key are the same one.
    pub(super) fn with_control(tag: &str) -> Self {
        let dir = s3drive_testkit::TestDir::new(&format!("cli-pool-control-{tag}"));
        let fleet = Arc::new(Fleet::builder(7).extend(profiles()).build());
        std::fs::write(dir.join("config.toml"), CONTROL_DOCUMENT).unwrap();
        let keys = s3drive_credentials::Keys::new("AKIAEXAMPLE", CONTROL_SECRET);
        let blob = s3drive_credentials::encrypt_for_member(
            &keys,
            "aws",
            "https://aws.example.com",
            s3drive_credentials::Scope::CurrentUser,
        )
        .unwrap();
        let path = s3drive_credentials::member_file_path(&dir.join("data"), "aws").unwrap();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(path, blob).unwrap();
        let world = Self { dir, fleet };
        world.catalog();
        world
    }

    pub(super) fn context(&self) -> Context {
        Context {
            config_path: self.dir.join("config.toml"),
            data_dir: self.dir.join("data"),
            now_ms: NOW,
        }
    }

    pub(super) fn config(&self) -> Config {
        Config::load(&self.dir.join("config.toml")).unwrap()
    }

    pub(super) fn catalog(&self) -> PoolCatalog {
        let path = self.context().catalog_path("prod");
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        let mut catalog = PoolCatalog::open(&path, PoolMeta::new("prod"), NOW).unwrap();
        catalog
            .sync_members(&self.config().pool.unwrap().to_pool().unwrap().members, NOW)
            .unwrap();
        catalog
    }

    pub(super) fn adapters(&self) -> Fake {
        Fake {
            stores: self.fleet.stores().into_iter().collect(),
        }
    }

    pub(super) fn run(&self, command: PoolCommand) -> Result<Report, CliError> {
        run_report_with(&self.context(), command, &self.adapters())
    }

    /// Bytes on a member, and the catalog row that says so.
    pub(super) fn seed(
        &self,
        key: &str,
        bytes: &[u8],
        copies: &[&str],
        expected: u8,
    ) -> Vec<String> {
        let mut locations = Vec::new();
        let mut etags = Vec::new();
        for (index, member) in copies.iter().enumerate() {
            let etag = self.fleet.member(member).put_external(key, bytes);
            etags.push(etag.clone());
            locations.push(CommittedLocation {
                member: (*member).to_owned(),
                physical_key: key.to_owned(),
                key_digest: None,
                endpoint_fingerprint: None,
                member_etag: Some(etag),
                member_size: Some(bytes.len() as u64),
                role: if index == 0 {
                    LocationRole::Primary
                } else {
                    LocationRole::Replica
                },
                state: LocationState::Present,
            });
        }
        let mut put = CommittedPut::new(key, bytes.len() as u64, ObjectOrigin::Created, NOW);
        put.copies_expected = expected;
        put.locations = locations;
        self.catalog().write(|tx| commit_put(tx, put)).unwrap();
        etags
    }

    /// One catalog row with an etag that is deliberately not the member's, and no
    /// bytes behind it: the two ways a copy can drift.
    pub(super) fn seed_row(&self, key: &str, size: u64, member: &str, etag: &str) {
        let mut put = CommittedPut::new(key, size, ObjectOrigin::Created, NOW);
        put.locations = vec![CommittedLocation {
            member: member.to_owned(),
            physical_key: key.to_owned(),
            key_digest: None,
            endpoint_fingerprint: None,
            member_etag: Some(etag.to_owned()),
            member_size: Some(size),
            role: LocationRole::Primary,
            state: LocationState::Present,
        }];
        self.catalog().write(|tx| commit_put(tx, put)).unwrap();
    }

    /// The managed namespace a pool mount uses, for reading its index in a test.
    pub(super) fn mode(&self) -> NamespaceMode {
        NamespaceMode::Managed(crate::engine::pool::pool_namespace().unwrap())
    }

    /// The index file a pool mount lists.
    pub(super) fn index_path(&self) -> std::path::PathBuf {
        crate::engine::Layout::under(self.context().data_dir.clone()).index("prod")
    }

    /// A member's lifecycle as the catalog has it, read without registering the
    /// document's members again: `sync_members` re-attaches a detached member whose
    /// document still names it, and that is exactly what this must not do.
    pub(super) fn lifecycle(&self, member: &str) -> String {
        let path = self.context().catalog_path("prod");
        PoolCatalog::open(&path, PoolMeta::new("prod"), NOW)
            .unwrap()
            .member(member)
            .unwrap()
            .unwrap()
            .lifecycle
    }

    /// Set a member's lifecycle the way an earlier run would have left it.
    pub(super) fn set_lifecycle(&self, member: &str, lifecycle: &str) {
        self.catalog()
            .write::<(), rusqlite::Error>(|tx| {
                tx.execute(
                    "UPDATE members SET lifecycle = ?2 WHERE id = ?1",
                    rusqlite::params![member, lifecycle],
                )?;
                Ok(())
            })
            .unwrap();
    }

    /// Every live object with the members that hold it, for "did anything move?".
    ///
    /// Read through the plain report connection, not through `Store::open`: opening
    /// a store re-registers the document's members, and a fixture must be able to
    /// look at the catalog without changing it.
    pub(super) fn snapshot(&self) -> Vec<(String, Vec<String>)> {
        let facts = super::catalog::Catalog::open(&self.context().catalog_path("prod"))
            .unwrap()
            .unwrap()
            .facts()
            .unwrap();
        facts
            .objects
            .iter()
            .map(|(object, locations)| {
                let mut members: Vec<String> =
                    locations.iter().map(|row| row.member_id.clone()).collect();
                members.sort();
                (object.key.clone(), members)
            })
            .collect()
    }
}

/// The adapters a test hands the command: the fleet's own members, by id.
pub(super) struct Fake {
    stores: BTreeMap<String, Arc<dyn ObjectStore>>,
}

impl Adapters for Fake {
    fn store(
        &self,
        member: &s3drive_config::pool::PoolMember,
        _config: &Config,
        _data_dir: &std::path::Path,
    ) -> Result<Arc<dyn ObjectStore>, CliError> {
        self.stores.get(&member.id).cloned().ok_or_else(|| {
            CliError::message(format!("the fake fleet has no member {:?}", member.id))
        })
    }
}

// ---------------------------------------------------------------------------
// verify
// ---------------------------------------------------------------------------

/// All four verdicts in one pass: a copy that is fine, one the member denies, one
/// that changed underneath the catalog, and a key the catalog never heard of.
#[test]
fn verify_prints_all_four_verdicts() {
    let world = World::new("verify");
    world.seed("ok.bin", b"okokok", &["aws"], 1);
    // a row with no bytes behind it: the member answers 404
    world.seed_row("gone.bin", 4, "aws", "e-gone");
    // bytes that are there, at another etag than the catalog recorded
    world.seed("moved.bin", b"1234", &["aws"], 1);
    {
        let mut catalog = world.catalog();
        catalog
            .write::<(), rusqlite::Error>(|tx| {
                tx.execute(
                    "UPDATE locations SET member_etag = 'e-stale' WHERE object_key = 'moved.bin'",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
    }
    // a key on the member the catalog does not know
    world.fleet.member("aws").put_external("loose.bin", b"who");

    let report = world
        .run(PoolCommand::Verify(VerifyArgs {
            name: "prod".to_owned(),
            member: Some("aws".to_owned()),
            sample: None,
            full: true,
            deep: false,
            json: false,
        }))
        .unwrap();
    // findings are a failed check: a script has to be able to branch on it
    assert_eq!(report.outcome.code(), 1, "{}", report.text);
    assert!(report.text.contains("ok 1"), "{}", report.text);
    assert!(report.text.contains("missing 1"), "{}", report.text);
    assert!(report.text.contains("differs 1"), "{}", report.text);
    assert!(report.text.contains("foreign 1"), "{}", report.text);
    assert!(report.text.contains("unreachable 0"), "{}", report.text);
    assert!(report.text.contains("gone.bin"), "{}", report.text);
    assert!(report.text.contains("loose.bin"), "{}", report.text);
    assert!(
        !report.text.contains("may \n             be detached")
            && !report.text.contains("may be detached"),
        "a dirty pass cannot back a detach: {}",
        report.text
    );
}

/// The JSON shape carries the same four verdicts and the schema stamp.
///
/// `--deep` is what makes a clean pass mean "the bytes were read": the fixture's
/// objects are seeded without a digest, so the pass reports them as unverifiable
/// rather than pretending it compared them.
#[test]
fn verify_json_carries_the_schema_and_the_verdicts() {
    let world = World::new("verify-json");
    world.seed("ok.bin", b"okokok", &["aws"], 1);

    let metadata = world
        .run(PoolCommand::Verify(VerifyArgs {
            name: "prod".to_owned(),
            member: None,
            sample: None,
            full: true,
            deep: false,
            json: true,
        }))
        .unwrap();
    let json: serde_json::Value = serde_json::from_str(&metadata.text).unwrap();
    let reports = json["reports"].as_array().unwrap();
    assert_eq!(
        reports[0]["detach_ready"], false,
        "size and etag are not the bytes"
    );
    assert_eq!(reports[0]["content"], false);

    let report = world
        .run(PoolCommand::Verify(VerifyArgs {
            name: "prod".to_owned(),
            member: None,
            sample: None,
            full: true,
            deep: true,
            json: true,
        }))
        .unwrap();
    let json: serde_json::Value = serde_json::from_str(&report.text).unwrap();
    assert_eq!(json["schema"], 1);
    let reports = json["reports"].as_array().unwrap();
    assert_eq!(reports.len(), 2, "every attached member is checked");
    assert_eq!(reports[0]["member"], "aws");
    assert_eq!(reports[0]["ok"], 1);
    assert_eq!(reports[0]["missing"], 0);
    assert_eq!(reports[0]["content"], true);
    assert_eq!(
        reports[0]["unverifiable"], 1,
        "the seeded row records no digest, so the bytes could not be compared"
    );
    assert_eq!(reports[0]["detach_ready"], true);
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
}

/// The clamp on what a metadata pass proves: bytes that changed under a catalog
/// whose size and etag still agree. Only `--deep` reads them, and it says `differs`.
#[test]
fn a_content_pass_catches_bytes_that_agree_on_size_and_etag() {
    use sha2::Digest as _;

    let world = World::new("verify-content");
    world.seed("a.bin", b"one", &["aws"], 1);
    let digest = s3drive_core::Checksum::from_digest(
        ChecksumAlgorithm::Sha256,
        &sha2::Sha256::digest(b"one"),
    )
    .unwrap();
    let stored = s3drive_catalog::federation::Checksum::from_core(&digest);
    world
        .catalog()
        .write::<(), rusqlite::Error>(move |tx| {
            tx.execute(
                "UPDATE objects SET checksum = ?1 WHERE key = 'a.bin'",
                [stored.to_string()],
            )?;
            Ok(())
        })
        .unwrap();

    // the member's copy is rewritten with the same length and its new etag is what
    // the catalog now holds: the two metadata answers agree, the bytes do not
    let replaced = world.fleet.member("aws").put_external("a.bin", b"TWO");
    world
        .catalog()
        .write::<(), rusqlite::Error>(move |tx| {
            tx.execute(
                "UPDATE locations SET member_etag = ?1 WHERE object_key = 'a.bin'",
                [replaced],
            )?;
            Ok(())
        })
        .unwrap();

    let shallow = world
        .run(PoolCommand::Verify(VerifyArgs {
            name: "prod".to_owned(),
            member: Some("aws".to_owned()),
            sample: None,
            full: true,
            deep: false,
            json: false,
        }))
        .unwrap();
    assert!(shallow.text.contains("ok 1"), "{}", shallow.text);

    let deep = world
        .run(PoolCommand::Verify(VerifyArgs {
            name: "prod".to_owned(),
            member: Some("aws".to_owned()),
            sample: None,
            full: true,
            deep: true,
            json: false,
        }))
        .unwrap();
    assert!(deep.text.contains("differs 1"), "{}", deep.text);
    assert!(
        deep.text.contains("the bytes are not the catalog's"),
        "{}",
        deep.text
    );
    assert_eq!(deep.outcome.code(), 1, "{}", deep.text);
}

// ---------------------------------------------------------------------------
// import
// ---------------------------------------------------------------------------

fn import(dry_run: bool, write_config: bool) -> PoolCommand {
    PoolCommand::Import(ImportArgs {
        pool: "prod".to_owned(),
        member: "r2".to_owned(),
        adopt: true,
        copy: false,
        policy: "namespace".to_owned(),
        dry_run,
        write_config,
    })
}

/// A dry run counts the conflict with another member's path, prints it, and writes
/// neither the catalog nor a byte.
#[test]
fn an_import_dry_run_prints_the_conflict_count() {
    let world = World::new("import-dry");
    world.seed("shared.bin", b"one", &["aws"], 1);
    world.fleet.member("r2").put_external("shared.bin", b"two");
    let before = world.snapshot();

    let report = world.run(import(true, false)).unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(
        report.text.contains("conflicts: 1 found"),
        "{}",
        report.text
    );
    assert!(
        report.text.contains("foreign/r2/shared.bin"),
        "{}",
        report.text
    );
    assert_eq!(world.snapshot(), before, "a dry run writes no row");
    assert!(
        world.fleet.writes_for("shared.bin").is_empty(),
        "and asks no member for a write"
    );
}

/// A real import creates the rows, reports the delta, and prints the document
/// change without writing it: the mode only lands with `--write-config`.
#[test]
fn a_real_import_writes_rows_and_prints_the_mode_change() {
    let world = World::new("import-run");
    world.seed("shared.bin", b"one", &["aws"], 1);
    world.fleet.member("r2").put_external("shared.bin", b"two");
    let document = std::fs::read_to_string(world.dir.join("config.toml")).unwrap();

    let report = world.run(import(false, false)).unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(report.text.contains("1 created"), "{}", report.text);
    assert!(
        report
            .text
            .contains("pool.members.r2.mode: \"managed\" -> \"import\""),
        "{}",
        report.text
    );
    assert!(
        report.text.contains("not written: pass --write-config"),
        "{}",
        report.text
    );
    assert_eq!(
        std::fs::read_to_string(world.dir.join("config.toml")).unwrap(),
        document,
        "the document is untouched without --write-config"
    );
    assert_eq!(
        world.snapshot(),
        vec![
            ("foreign/r2/shared.bin".to_owned(), vec!["r2".to_owned()]),
            ("shared.bin".to_owned(), vec!["aws".to_owned()]),
        ],
        "the loser landed under the namespace, the winner kept its path"
    );

    // a second pass is the delta of zero the command promises
    let again = world.run(import(false, false)).unwrap();
    assert!(again.text.contains("0 created"), "{}", again.text);
}

/// The imported keys are bound into the volume's index, so they appear in `S:\`.
///
/// Before this, the same pass printed `1 created` and left the volume empty: the
/// sink was a `DiscardSink`. Now every key the pass adopts becomes an index entry
/// at its logical path, bound to the catalog key itself, and the report says how
/// many of them the volume lists.
#[test]
fn an_import_binds_the_keys_it_adopts_into_the_volume_index() {
    let world = World::new("import-volume");
    world.seed("shared.bin", b"one", &["aws"], 1);
    world.fleet.member("r2").put_external("shared.bin", b"two");

    let report = world.run(import(false, false)).unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(report.text.contains("1 created"), "{}", report.text);
    assert!(
        report.text.contains("volume:   1 of 1"),
        "the volume count is stated and is one: {}",
        report.text
    );
    assert!(
        report.text.contains("appear in S:\\ at their key's path"),
        "{}",
        report.text
    );
    assert!(
        !report
            .text
            .contains("nothing in this build makes them appear"),
        "the old dead end is gone: {}",
        report.text
    );

    // the index the mount lists now holds an entry bound to the catalog key
    let index = MetadataDb::open_read_only(&world.index_path(), world.mode()).unwrap();
    let entry = index.resolve_path_str("foreign/r2/shared.bin").unwrap();
    assert_eq!(entry.kind, EntryKind::File);
    assert_eq!(
        entry.object_key, "foreign/r2/shared.bin",
        "the entry addresses the catalog key, not an id-shaped one"
    );
    assert_eq!(entry.size, 3);
    assert_eq!(
        entry.revision.etag.as_deref(),
        Some("p1"),
        "the pool revision the import committed"
    );
    assert!(
        index.resolve_path_str("shared.bin").is_err(),
        "the winner on aws was not part of this pass"
    );

    // a dry run writes neither the catalog nor the index and says so
    let dry = World::new("import-volume-dry");
    dry.seed("shared.bin", b"one", &["aws"], 1);
    dry.fleet.member("r2").put_external("shared.bin", b"two");
    let dry_report = dry.run(import(true, false)).unwrap();
    assert!(
        dry_report
            .text
            .contains("a dry run writes no index; the 1 key(s) it would put in the catalog"),
        "{}",
        dry_report.text
    );
    assert!(
        !dry.index_path().is_file(),
        "a dry run creates no index file on disk"
    );
}

/// `pool rebuild-index` adopts what the catalog already holds — imported,
/// attached, restored or written from another host — and never replaces a path
/// the index already binds to a different key.
#[test]
fn rebuild_index_adopts_the_catalog_and_leaves_conflicts_alone() {
    let world = World::new("rebuild-index");
    world.seed("photos/a.jpg", b"aaa", &["aws"], 1);
    world.seed("photos/b.jpg", b"bbb", &["aws"], 1);
    world.seed("CON.txt", b"bad", &["aws"], 1);

    // the index already holds a different key at photos/a.jpg
    let at = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_millis(NOW);
    std::fs::create_dir_all(world.index_path().parent().unwrap()).unwrap();
    {
        let mut index = MetadataDb::open(&world.index_path(), world.mode(), at).unwrap();
        let root = index.root_id();
        let dir = index.create_dir(root, "photos", at).unwrap();
        index
            .adopt_file(
                dir.id,
                "a.jpg",
                1,
                Revision::new(Some("p1"), None),
                "elsewhere/a.jpg",
                at,
            )
            .unwrap();
    }

    let report = world
        .run(PoolCommand::RebuildIndex(RebuildIndexArgs {
            pool: "prod".to_owned(),
        }))
        .unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(
        report.text.contains("3 objects from the pool catalog"),
        "{}",
        report.text
    );
    assert!(report.text.contains("1 file adopted"), "{}", report.text);
    assert!(report.text.contains("1 conflict"), "{}", report.text);
    assert!(
        report.text.contains("unrepresentable on Windows"),
        "{}",
        report.text
    );
    assert!(
        report.text.contains("CON.txt"),
        "the unusable name is named: {}",
        report.text
    );
    assert!(
        report.text.contains("a conflicting path is never replaced"),
        "{}",
        report.text
    );

    let index = MetadataDb::open_read_only(&world.index_path(), world.mode()).unwrap();
    let adopted = index.resolve_path_str("photos/b.jpg").unwrap();
    assert_eq!(adopted.object_key, "photos/b.jpg");
    assert_eq!(adopted.size, 3);
    assert_eq!(adopted.revision.etag.as_deref(), Some("p1"));
    let kept = index.resolve_path_str("photos/a.jpg").unwrap();
    assert_eq!(kept.object_key, "elsewhere/a.jpg", "the old binding stands");
    assert!(index.resolve_path_str("CON.txt").is_err());

    // a second run adopts nothing new
    let again = world
        .run(PoolCommand::RebuildIndex(RebuildIndexArgs {
            pool: "prod".to_owned(),
        }))
        .unwrap();
    assert!(again.text.contains("0 files adopted"), "{}", again.text);
    assert!(again.text.contains("1 already bound"), "{}", again.text);
    let after = MetadataDb::open_read_only(&world.index_path(), world.mode()).unwrap();
    assert_eq!(after.entry_count().unwrap(), index.entry_count().unwrap());
}

/// A pool with no catalog yet has nothing to adopt, and the verb says so
/// instead of creating an empty catalog on the way to a zero report.
#[test]
fn rebuild_index_refuses_a_pool_with_no_catalog() {
    let world = World::new("rebuild-no-catalog");
    // the World constructor opens a catalog, so point the context at a fresh
    // data directory that has none
    let mut context = world.context();
    context.data_dir = world.dir.join("empty-data");
    let error = super::run_report_with(
        &context,
        PoolCommand::RebuildIndex(RebuildIndexArgs {
            pool: "prod".to_owned(),
        }),
        &world.adapters(),
    )
    .unwrap_err();
    assert!(error.to_string().contains("has no catalog"), "{error}");
    assert!(
        !world.dir.join("empty-data/pools/prod/catalog.db").is_file(),
        "a refusal creates nothing"
    );
}

/// `--write-config` is what edits the document, and it does so surgically.
#[test]
fn write_config_records_the_new_mode() {
    let world = World::new("import-write");
    world.fleet.member("r2").put_external("lonely.bin", b"x");

    let report = world.run(import(false, true)).unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    let document = std::fs::read_to_string(world.dir.join("config.toml")).unwrap();
    assert!(
        document.contains("mode = \"import\""),
        "the member's mode landed: {document}"
    );
    assert!(
        document.contains("# the pool") || document.contains("[[pool.members]]"),
        "the rest of the document is intact: {document}"
    );
    assert!(world.dir.join("config.toml.bak").is_file(), "a .bak first");
}

// ---------------------------------------------------------------------------
// analytics
// ---------------------------------------------------------------------------

/// `pool analytics` fills the day it prints and prunes the days it no longer keeps.
///
/// Before this wiring, neither `rollup` nor `prune` had a caller: the history table
/// said "no day has a recorded sample" forever and nothing ever left the table.
#[test]
fn analytics_rolls_today_up_and_prunes_the_window_out() {
    let world = World::new("analytics-day");
    world.seed("a.bin", b"1234", &["aws"], 1);
    // a row from before the retention window, as an old session would have left it
    world
        .catalog()
        .write::<(), rusqlite::Error>(|tx| {
            tx.execute(
                "INSERT INTO counters_daily(day, member_id, puts) VALUES ('2000-01-01', 'aws', 3)",
                [],
            )?;
            Ok(())
        })
        .unwrap();

    let report = world
        .run(PoolCommand::Analytics {
            name: Some("prod".to_owned()),
            days: 7,
            json: false,
        })
        .unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(
        report.text.contains("history:    1 day"),
        "today's sample was rolled up and printed: {}",
        report.text
    );
    assert!(
        !report.text.contains("no day has a recorded sample"),
        "{}",
        report.text
    );

    let old: i64 = world
        .catalog()
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT COUNT(*) FROM counters_daily WHERE day = '2000-01-01'",
                [],
                |row| row.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(old, 0, "the day outside the window was pruned");

    // and the day the report printed is the day the catalog now holds
    let today: i64 = world
        .catalog()
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT COUNT(*) FROM counters_daily WHERE objects > 0",
                [],
                |row| row.get(0),
            )?)
        })
        .unwrap();
    assert!(today >= 1, "the rollup wrote its own sample for today");
}
