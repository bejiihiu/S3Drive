//! The fixtures every pool test builds on: a scratch document, a scratch data
//! directory, and a catalog restored from a snapshot document the crate itself
//! wrote. No mount, no network, no bucket.
//!
//! The catalog is built the way a real one is, which keeps these tests honest
//! about the schema: a rename in the catalog's rows breaks the compile here.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_catalog::federation::model::{
    JournalOp, JournalRow, JournalState, LocationRole, LocationRow, LocationState, MemberRow,
    ObjectOrigin, ObjectRow, ObjectState,
};
use s3drive_catalog::federation::schema::FORMAT_VERSION;
use s3drive_catalog::federation::snapshot::{
    RestoreCheck, SnapshotDoc, SnapshotObject, snapshot_restore,
};

use super::Context;
use super::command::NewMember;
pub(super) const NOW: u64 = 1_700_000_000_000;
pub(super) const GIB: u64 = 1 << 30;

/// A scratch document plus a scratch data directory, both under one guard.
pub(super) struct Fixture {
    pub(super) dir: s3drive_testkit::TestDir,
}

impl Fixture {
    pub(super) fn new(tag: &str) -> Self {
        Self {
            dir: s3drive_testkit::TestDir::new(&format!("cli-pool-{tag}")),
        }
    }

    /// Write the document and answer with a context for it.
    pub(super) fn document(&self, text: &str) -> Context {
        let path = self.dir.join("config.toml");
        std::fs::write(&path, text).unwrap();
        self.context()
    }

    pub(super) fn context(&self) -> Context {
        Context {
            config_path: self.dir.join("config.toml"),
            data_dir: self.dir.join("data"),
            now_ms: NOW,
        }
    }

    pub(super) fn text(&self) -> String {
        std::fs::read_to_string(self.dir.join("config.toml")).unwrap()
    }
}

// ---------------------------------------------------------------------------
// the fixture catalog
// ---------------------------------------------------------------------------

pub(super) fn member_row(id: &str, health: &str, lifecycle: &str, limit: Option<u64>) -> MemberRow {
    MemberRow {
        id: id.to_owned(),
        provider: if id == "r2" { "r2" } else { "s3" }.to_owned(),
        endpoint: format!("https://{id}.example.com"),
        region: "auto".to_owned(),
        bucket: format!("{id}-bucket"),
        prefix: String::new(),
        mode: "managed".to_owned(),
        weight: 1,
        capacity_limit: limit,
        failure_domain: format!("provider:{id}"),
        health: health.to_owned(),
        lifecycle: lifecycle.to_owned(),
        health_at_ms: Some(NOW - 3_600_000),
        added_at_ms: NOW - 86_400_000,
        detached_at_ms: None,
    }
}

pub(super) fn object(key: &str, size: u64, expected: u8) -> ObjectRow {
    ObjectRow {
        key: key.to_owned(),
        size,
        version: 1,
        checksum: None,
        content_type: None,
        created_at_ms: NOW - 1_000,
        modified_at_ms: NOW - 1_000,
        state: ObjectState::Live,
        deleted_at_ms: None,
        copies_expected: expected,
        origin: ObjectOrigin::Created,
    }
}

pub(super) fn location(key: &str, member: &str, size: u64, state: LocationState) -> LocationRow {
    LocationRow {
        object_key: key.to_owned(),
        member_id: member.to_owned(),
        physical_key: format!("{member}/{key}"),
        key_digest: None,
        endpoint_fingerprint: None,
        member_etag: Some("etag".to_owned()),
        member_size: Some(size),
        role: LocationRole::Primary,
        state,
        verified_at_ms: None,
        written_at_ms: NOW - 1_000,
    }
}

pub(super) fn journal(seq: u64, state: JournalState) -> JournalRow {
    JournalRow {
        seq,
        op: JournalOp::Move,
        object_key: "a.bin".to_owned(),
        src_member: Some("aws".to_owned()),
        dst_member: Some("r2".to_owned()),
        src_physical: Some("aws/a.bin".to_owned()),
        dst_physical: Some("r2/a.bin".to_owned()),
        expected_version: Some(1),
        bytes: Some(1 << 20),
        checksum: None,
        state,
        attempts: 0,
        created_at_ms: NOW - 60_000,
        touched_at_ms: NOW - 60_000,
        detail: None,
    }
}

/// Two members, one healthy object with two copies, one object missing its
/// replica, and one open journal row.
pub(super) fn fixture_doc() -> SnapshotDoc {
    SnapshotDoc {
        format_version: FORMAT_VERSION,
        epoch: "epoch-1".to_owned(),
        pool: "prod".to_owned(),
        membership_epoch: 3,
        seq: 7,
        members: vec![
            member_row("aws", "healthy", "attached", Some(100 * GIB)),
            member_row("r2", "degraded", "attached", Some(100 * GIB)),
        ],
        objects: vec![
            SnapshotObject {
                object: object("a.bin", 1 << 20, 2),
                locations: vec![
                    location("a.bin", "aws", 1 << 20, LocationState::Present),
                    location("a.bin", "r2", 1 << 20, LocationState::Present),
                ],
            },
            SnapshotObject {
                object: object("b.bin", 2 << 20, 2),
                locations: vec![location("b.bin", "aws", 2 << 20, LocationState::Missing)],
            },
        ],
        journal: vec![
            journal(5, JournalState::Committed),
            journal(7, JournalState::Pending),
        ],
    }
}

/// Restore `doc` into the catalog path the context would use.
pub(super) fn seed_catalog(context: &Context, doc: &SnapshotDoc) {
    let path = context.catalog_path(&doc.pool);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    let json = serde_json::to_vec(doc).unwrap();
    snapshot_restore(&path, json.as_slice(), &RestoreCheck::bare(), NOW).unwrap();
}

/// The document every read verb is run against.
pub(super) fn pool_document() -> String {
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
"
    .to_owned()
}

pub(super) const EMPTY_DOCUMENT: &str = "\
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

/// One member as the command line would describe it, with the control member's
/// statement about conditional writes already made.
pub(super) fn new_member(id: &str) -> NewMember {
    NewMember {
        id: id.to_owned(),
        provider: "s3".to_owned(),
        endpoint: "https://s3.example.com".to_owned(),
        bucket: "assets".to_owned(),
        prefix: String::new(),
        region: "auto".to_owned(),
        mode: "managed".to_owned(),
        capacity_limit: None,
        weight: 1,
        failure_domain: None,
        allow_insecure: false,
        allow_private_addresses: false,
        conditional_writes: "confirmed".to_owned(),
    }
}
