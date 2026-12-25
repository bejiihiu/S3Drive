//! A scratch document, a scratch data directory and a catalog built by the
//! catalog crate's own restore path. No mount, no network, no bucket.
//!
//! The catalog is produced the way a real one is -- `snapshot_restore` writes the
//! schema, the member rows, the objects, their copies and the `capacity` ledger
//! that the copies add up to -- so a rename in the catalog's rows breaks the
//! compile here instead of shifting a column in a fixture nobody looks at. The
//! two things the restore deliberately does not carry (reservations, a second
//! journal row) are written by hand where a test needs them, and the comment at
//! the call site says so.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::PathBuf;

use rusqlite::Connection;
use s3drive_catalog::federation::model::{
    JournalOp, JournalRow, JournalState, LocationRole, LocationRow, LocationState, MemberRow,
    ObjectOrigin, ObjectRow, ObjectState,
};
use s3drive_catalog::federation::schema::FORMAT_VERSION;
use s3drive_catalog::federation::snapshot::{
    RestoreCheck, SnapshotDoc, SnapshotObject, snapshot_restore,
};

/// The instant every fixture stamps, so an age in a report is a subtraction.
pub(crate) const NOW: u64 = 1_700_000_000_000;
/// One gibibyte, for limits that read as capacities.
pub(crate) const GIB: u64 = 1 << 30;

/// A scratch tree with a document and a data directory inside it.
pub(crate) struct Fixture {
    pub(crate) dir: s3drive_testkit::TestDir,
}

impl Fixture {
    pub(crate) fn new(tag: &str) -> Self {
        Self {
            dir: s3drive_testkit::TestDir::new(&format!("cli-status-pool-{tag}")),
        }
    }

    /// Write the document and answer with its path.
    pub(crate) fn document(&self, text: &str) -> PathBuf {
        let path = self.dir.join("config.toml");
        std::fs::write(&path, text).unwrap();
        path
    }

    /// `%ProgramData%\S3Drive` for this fixture.
    pub(crate) fn data_dir(&self) -> PathBuf {
        self.dir.join("data")
    }

    /// A restored catalog under the data directory, the way a mount leaves it.
    pub(crate) fn seed(&self, doc: &SnapshotDoc) -> PathBuf {
        self.seed_as(&doc.pool, doc)
    }

    /// The same, in another pool's directory: the file a mount of `under` would
    /// open, holding somebody else's catalog.
    pub(crate) fn seed_as(&self, under: &str, doc: &SnapshotDoc) -> PathBuf {
        let path = self.data_dir().join("pools").join(under).join("catalog.db");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let json = serde_json::to_vec(doc).unwrap();
        snapshot_restore(&path, json.as_slice(), &RestoreCheck::bare(), NOW).unwrap();
        path
    }

    /// The same, with a live connection for the rows a snapshot does not carry.
    pub(crate) fn open(&self, pool: &str) -> Connection {
        let path = self.data_dir().join("pools").join(pool).join("catalog.db");
        Connection::open(path).unwrap()
    }
}

pub(crate) fn member_row(id: &str, health: &str, lifecycle: &str, limit: Option<u64>) -> MemberRow {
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

pub(crate) fn object(key: &str, size: u64, expected: u8) -> ObjectRow {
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

pub(crate) fn location(key: &str, member: &str, size: u64, state: LocationState) -> LocationRow {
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

/// An intent nobody has touched since `touched_at_ms`.
pub(crate) fn intent(seq: u64, state: JournalState, touched_at_ms: u64) -> JournalRow {
    JournalRow {
        seq,
        op: JournalOp::Move,
        object_key: "customer/payroll-2019.xlsx".to_owned(),
        src_member: Some("aws".to_owned()),
        dst_member: Some("r2".to_owned()),
        src_physical: Some("aws/one".to_owned()),
        dst_physical: Some("r2/one".to_owned()),
        expected_version: Some(1),
        bytes: Some(1 << 20),
        checksum: None,
        state,
        attempts: 0,
        created_at_ms: touched_at_ms,
        touched_at_ms,
        detail: None,
    }
}

/// Two healthy members, two objects that hold the two copies their write
/// promised, and one committed journal row at the watermark.
pub(crate) fn healthy(pool: &str) -> SnapshotDoc {
    SnapshotDoc {
        format_version: FORMAT_VERSION,
        epoch: "epoch-1".to_owned(),
        pool: pool.to_owned(),
        membership_epoch: 1,
        seq: 7,
        members: vec![
            member_row("aws", "healthy", "attached", Some(100 * GIB)),
            member_row("r2", "healthy", "attached", Some(100 * GIB)),
        ],
        objects: vec![
            SnapshotObject {
                object: object("one.bin", 1 << 20, 2),
                locations: vec![
                    location("one.bin", "aws", 1 << 20, LocationState::Present),
                    location("one.bin", "r2", 1 << 20, LocationState::Present),
                ],
            },
            SnapshotObject {
                object: object("two.bin", 2 << 20, 2),
                locations: vec![
                    location("two.bin", "aws", 2 << 20, LocationState::Present),
                    location("two.bin", "r2", 2 << 20, LocationState::Present),
                ],
            },
        ],
        journal: vec![intent(7, JournalState::Committed, NOW - 3_600_000)],
    }
}

/// The document every pool read is run against: a quota pool of two members,
/// both proven, with the control area on `aws`.
pub(crate) fn document() -> String {
    "\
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

[[pool.members]]
id = \"r2\"
provider = \"r2\"
endpoint = \"https://r2.example.com\"
bucket = \"r2-bucket\"
capacity_limit = \"100GiB\"
use_installer_credentials = false

[pool.members.capabilities]
conditional_writes = \"confirmed\"
"
    .to_owned()
}

/// The same document with one member never probed: the pool still loads (the
/// control member is proven), and it places nothing on `r2`.
pub(crate) fn document_with_unproven_r2() -> String {
    "\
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

[[pool.members]]
id = \"r2\"
provider = \"r2\"
endpoint = \"https://r2.example.com\"
bucket = \"r2-bucket\"
capacity_limit = \"100GiB\"
use_installer_credentials = false
"
    .to_owned()
}
