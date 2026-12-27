//! Shared fixture for the v2 -> v3 migration tests: a frozen v2 catalog file
//! (0.1.0 DDL + user_version 2), real `Fleet` over `s3drive-fault-tests` fake
//! members with the old objects seeded on them, the real placement engine and
//! a `MigrateRequest` builder that builds a fresh control plane per run.
//!
//! The v2 DDL is copied here on purpose: it is history, not live schema code.

#![allow(clippy::unwrap_used, clippy::expect_used, dead_code)]

use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use rusqlite::{Connection, params};
use s3drive_capacity::PoolLimits;
use s3drive_catalog::legacy_v2::LEGACY_SCHEMA_VERSION;
use s3drive_catalog::pool::control::MacKey;
use s3drive_catalog::pool::{
    CatalogError, ChunkId as CatChunkId, PoolCatalog, PoolMeta, chunk_get, file_get,
    pieces_of_chunk, refs_of_generation,
};
use s3drive_chunk::{
    BlockCache, ChunkPolicy, MigrateError, MigrateOptions, MigratePaths, MigrateReport,
    MigrateRequest, PieceReader, ReadMembers, fleet_health_map, migrate_v2,
};
use s3drive_core::{Checksum, ChecksumAlgorithm, ObjectKey};
use s3drive_fault_tests::fleet::{FakeMember, Fleet as FakeFleet, MemberProfile};
use s3drive_fleet::Fleet;
use s3drive_pool::{
    ConditionalWriteSupport, Endpoint, FailureDomain, HostPolicy, MemberId, MemberSet,
    MetadataPolicy, PiecePlacement, Pool, PoolId, ProviderKind,
};
use s3drive_testkit::TestDir;
use tokio_util::sync::CancellationToken;

pub const NOW: u64 = 1_700_000_000_000;

pub const LOCK_KEY: &str = ".s3drive/locks/exclusive.json";

const V2_DDL: &str = "
CREATE TABLE pool_state (
  id             INTEGER PRIMARY KEY CHECK (id = 1),
  name           TEXT    NOT NULL,
  epoch          TEXT    NOT NULL,
  seq            INTEGER NOT NULL,
  format_version INTEGER NOT NULL,
  membership_epoch INTEGER NOT NULL DEFAULT 1,
  created_at_ms  INTEGER NOT NULL,
  updated_at_ms  INTEGER NOT NULL
);
CREATE TABLE members (
  id            TEXT PRIMARY KEY,
  provider      TEXT NOT NULL,
  endpoint      TEXT NOT NULL,
  region        TEXT NOT NULL,
  bucket        TEXT NOT NULL,
  prefix        TEXT NOT NULL,
  mode          TEXT NOT NULL,
  weight        INTEGER NOT NULL DEFAULT 1,
  capacity_limit INTEGER,
  failure_domain TEXT NOT NULL,
  health        TEXT NOT NULL,
  lifecycle     TEXT NOT NULL,
  health_at_ms  INTEGER,
  added_at_ms   INTEGER NOT NULL,
  detached_at_ms INTEGER,
  UNIQUE (endpoint, bucket, prefix)
);
CREATE TABLE objects (
  key             TEXT PRIMARY KEY,
  size            INTEGER NOT NULL,
  version         INTEGER NOT NULL,
  checksum        TEXT,
  content_type    TEXT,
  created_at_ms   INTEGER NOT NULL,
  modified_at_ms  INTEGER NOT NULL,
  state           TEXT NOT NULL,
  deleted_at_ms   INTEGER,
  copies_expected INTEGER NOT NULL,
  origin          TEXT NOT NULL,
  CHECK (state IN ('live','deleted')),
  CHECK (version >= 1)
);
CREATE INDEX objects_recent_del  ON objects(deleted_at_ms) WHERE state = 'deleted';
CREATE TABLE locations (
  object_key    TEXT NOT NULL REFERENCES objects(key) ON DELETE CASCADE,
  member_id     TEXT NOT NULL REFERENCES members(id),
  physical_key  TEXT NOT NULL,
  key_digest    TEXT,
  endpoint_fingerprint TEXT,
  member_etag   TEXT,
  member_size   INTEGER,
  role          TEXT NOT NULL,
  state         TEXT NOT NULL,
  verified_at_ms INTEGER,
  written_at_ms  INTEGER NOT NULL,
  PRIMARY KEY (object_key, member_id)
);
CREATE INDEX locations_member   ON locations(member_id, state);
CREATE INDEX locations_physical ON locations(member_id, physical_key);
CREATE TABLE journal (
  seq              INTEGER PRIMARY KEY AUTOINCREMENT,
  op               TEXT    NOT NULL,
  object_key       TEXT    NOT NULL,
  src_member       TEXT,
  dst_member       TEXT,
  src_physical     TEXT,
  dst_physical     TEXT,
  expected_version INTEGER,
  bytes            INTEGER,
  checksum         TEXT,
  state            TEXT    NOT NULL,
  attempts         INTEGER NOT NULL DEFAULT 0,
  created_at_ms    INTEGER NOT NULL,
  touched_at_ms    INTEGER NOT NULL,
  detail           TEXT
);
CREATE INDEX journal_open   ON journal(state, created_at_ms);
CREATE INDEX journal_object ON journal(object_key, seq);
CREATE TABLE capacity (
  member_id        TEXT PRIMARY KEY REFERENCES members(id),
  reported_used    INTEGER,
  reported_at_ms   INTEGER,
  reported_source  TEXT NOT NULL DEFAULT 'none',
  indexed_used     INTEGER NOT NULL DEFAULT 0,
  reserve_floor    INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE reservations (
  id            TEXT PRIMARY KEY,
  member_id     TEXT NOT NULL REFERENCES members(id),
  object_key    TEXT NOT NULL,
  seq           INTEGER,
  bytes         INTEGER NOT NULL,
  created_at_ms INTEGER NOT NULL,
  touched_at_ms INTEGER NOT NULL
);
CREATE INDEX reservations_member ON reservations(member_id);
CREATE INDEX reservations_key    ON reservations(object_key);
CREATE TABLE multipart (
  upload_key       TEXT PRIMARY KEY,
  object_key       TEXT NOT NULL,
  member_id        TEXT NOT NULL REFERENCES members(id),
  physical_key     TEXT NOT NULL,
  layout_part_size   INTEGER,
  layout_object_size INTEGER,
  bytes_reserved   INTEGER NOT NULL DEFAULT 0,
  expected_version INTEGER,
  started_at_ms    INTEGER NOT NULL,
  touched_at_ms    INTEGER NOT NULL
);
CREATE TABLE placement_counters (
  member_id      TEXT PRIMARY KEY REFERENCES members(id),
  objects        INTEGER NOT NULL DEFAULT 0,
  last_placed_ms INTEGER
);
CREATE TABLE counters_daily (
  day         TEXT NOT NULL,
  member_id   TEXT NOT NULL,
  puts        INTEGER NOT NULL DEFAULT 0,
  gets        INTEGER NOT NULL DEFAULT 0,
  deletes     INTEGER NOT NULL DEFAULT 0,
  bytes_written INTEGER NOT NULL DEFAULT 0,
  bytes_read    INTEGER NOT NULL DEFAULT 0,
  physical_sampled INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (day, member_id)
);
ALTER TABLE counters_daily ADD COLUMN logical_bytes INTEGER NOT NULL DEFAULT 0;
ALTER TABLE counters_daily ADD COLUMN objects INTEGER NOT NULL DEFAULT 0;
";

/// One old copy to seed on a member and record in `locations`.
pub struct CopySpec {
    pub member: &'static str,
    pub physical: &'static str,
}

impl CopySpec {
    pub fn new(member: &'static str, physical: &'static str) -> Self {
        Self { member, physical }
    }
}

/// One v2 live object: bytes on its copies, one `objects` row, one `locations`
/// row per copy (etag taken from the fake member after seeding).
pub struct ObjectSpec {
    pub key: &'static str,
    pub data: Vec<u8>,
    pub with_checksum: bool,
    pub copies: Vec<CopySpec>,
}

impl ObjectSpec {
    pub fn new(key: &'static str, data: &[u8], copies: Vec<CopySpec>) -> Self {
        Self {
            key,
            data: data.to_vec(),
            with_checksum: true,
            copies,
        }
    }

    pub fn without_checksum(mut self) -> Self {
        self.with_checksum = false;
        self
    }
}

pub struct Fixture {
    pub dir: TestDir,
    pub v2_path: PathBuf,
    pub fleet: Arc<Fleet>,
    pub placement: Arc<dyn PiecePlacement>,
    pub policy: ChunkPolicy,
    pub limits: PoolLimits,
    pub dedup_key: Option<[u8; 32]>,
    pub fake: FakeFleet,
    secret: [u8; 32],
}

impl Fixture {
    /// A pool with `members` (`(id, failure_domain)`) and `objects` seeded on
    /// the fake members and in a fresh v2 catalog.
    pub fn new(tag: &str, members: &[(&str, &str)], objects: Vec<ObjectSpec>) -> Self {
        Self::new_with_prefix(tag, members, objects, |_| String::new())
    }

    /// The same fixture with each member's configured key prefix chosen by
    /// `prefix_for`; old v2 copy keys stay raw bucket keys, as v2 wrote them.
    pub fn new_with_prefix(
        tag: &str,
        members: &[(&str, &str)],
        objects: Vec<ObjectSpec>,
        prefix_for: impl Fn(&str) -> String,
    ) -> Self {
        let mut specs = Vec::new();
        for (name, domain) in members {
            let id = MemberId::new(*name).unwrap();
            let endpoint = Endpoint::parse(
                &format!("https://{name}.example.com"),
                &HostPolicy::strict(),
            )
            .unwrap();
            let mut spec = s3drive_pool::MemberSpec::new(
                id,
                ProviderKind::S3,
                endpoint,
                "auto",
                format!("{name}-bucket"),
            )
            .unwrap();
            // the fixture's baseline has no member prefix; `new_with_prefix`
            // exercises the prefixed path explicitly
            spec.prefix = prefix_for(name);
            spec.failure_domain = Some(FailureDomain::parse(&format!("named:{domain}")).unwrap());
            spec.conditional_writes = ConditionalWriteSupport::Confirmed;
            spec.capacity_limit = Some(1 << 30);
            spec.validate().unwrap();
            specs.push(spec);
        }
        let control = specs[0].id.clone();
        let set = MemberSet::new(specs.clone()).unwrap();
        let pool = Pool::new(
            PoolId::new("test-pool").unwrap(),
            set,
            MetadataPolicy::new(control.clone()),
        )
        .unwrap();

        let profiles: Vec<MemberProfile> = members
            .iter()
            .map(|(name, domain)| {
                MemberProfile::new(*name)
                    .domain(*domain)
                    .conditional_writes(true)
                    .multipart(true)
                    .copy(false)
            })
            .collect();
        let fake = FakeFleet::builder(7).extend(profiles).build();
        let mut builder = Fleet::builder(pool.clone(), control);
        for spec in &specs {
            builder = builder.member(spec.clone(), fake.handle(spec.id.as_str()));
        }
        let fleet = Arc::new(builder.build().unwrap());
        let engine = s3drive_placement::PlacementEngine::new(pool.placement.clone()).unwrap();
        let placement: Arc<dyn PiecePlacement> = Arc::new(engine);

        let dir = TestDir::new(tag);
        let v2_path = dir.join("catalog.db");
        let conn = Connection::open(&v2_path).unwrap();
        conn.execute_batch("PRAGMA journal_mode = WAL;").unwrap();
        conn.execute_batch(V2_DDL).unwrap();
        conn.pragma_update(None, "user_version", LEGACY_SCHEMA_VERSION)
            .unwrap();
        conn.execute(
            "INSERT INTO pool_state(id, name, epoch, seq, format_version, membership_epoch,
                 created_at_ms, updated_at_ms)
             VALUES (1, 'test-pool', 'legacy-epoch', 3, 1, 2, 10, 20)",
            [],
        )
        .unwrap();
        for (name, domain) in members {
            conn.execute(
                "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode,
                     weight, capacity_limit, failure_domain, health, lifecycle, health_at_ms,
                     added_at_ms, detached_at_ms)
                 VALUES (?1, 's3', ?2, 'auto', ?3, ?4, 'managed', 1, ?5, ?6, 'healthy',
                     'attached', 30, 10, NULL)",
                params![
                    name,
                    format!("https://{name}.example.com"),
                    format!("{name}-bucket"),
                    prefix_for(name),
                    1_i64 << 30,
                    format!("named:{domain}"),
                ],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO capacity(member_id, reported_used, reported_at_ms, reported_source,
                     indexed_used, reserve_floor)
                 VALUES (?1, 100, 50, 'cloudwatch', 0, 7)",
                params![name],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO placement_counters(member_id, objects, last_placed_ms)
                 VALUES (?1, 3, 60)",
                params![name],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO counters_daily(day, member_id, puts, gets, deletes, bytes_written,
                     bytes_read, physical_sampled, logical_bytes, objects)
                 VALUES ('2026-12-24', ?1, 2, 1, 0, 200, 100, 50, 40, 1)",
                params![name],
            )
            .unwrap();
        }
        for object in &objects {
            let checksum = if object.with_checksum {
                let digest: [u8; 32] = {
                    use sha2::{Digest as _, Sha256};
                    Sha256::digest(&object.data).into()
                };
                Some(format!(
                    "sha256:{}",
                    Checksum::from_digest(ChecksumAlgorithm::Sha256, &digest)
                        .unwrap()
                        .value()
                ))
            } else {
                None
            };
            let origin = if object.key.starts_with("foreign/") {
                "imported"
            } else {
                "created"
            };
            conn.execute(
                "INSERT INTO objects(key, size, version, checksum, content_type, created_at_ms,
                     modified_at_ms, state, deleted_at_ms, copies_expected, origin)
                 VALUES (?1, ?2, 1, ?3, NULL, 10, 20, 'live', NULL, ?4, ?5)",
                params![
                    object.key,
                    object.data.len() as i64,
                    checksum,
                    object.copies.len() as i64,
                    origin,
                ],
            )
            .unwrap();
            for (index, copy) in object.copies.iter().enumerate() {
                let etag = fake
                    .handle(copy.member)
                    .put_external(copy.physical, &object.data);
                conn.execute(
                    "INSERT INTO locations(object_key, member_id, physical_key, key_digest,
                         endpoint_fingerprint, member_etag, member_size, role, state,
                         verified_at_ms, written_at_ms)
                     VALUES (?1, ?2, ?3, NULL, NULL, ?4, ?5, ?6, 'present', 30, 20)",
                    params![
                        object.key,
                        copy.member,
                        copy.physical,
                        etag,
                        object.data.len() as i64,
                        if index == 0 { "primary" } else { "replica" },
                    ],
                )
                .unwrap();
            }
        }
        drop(conn);
        Self {
            dir,
            v2_path,
            fleet,
            placement,
            policy: ChunkPolicy {
                chunk_size: 4 << 20,
                ..ChunkPolicy::default()
            },
            limits: PoolLimits::default(),
            dedup_key: None,
            fake,
            secret: [0x42; 32],
        }
    }

    pub fn pool_dir(&self) -> &Path {
        self.dir.path()
    }

    pub async fn run_at(
        &self,
        opts: &MigrateOptions,
        now_ms: u64,
        cancel: CancellationToken,
    ) -> Result<MigrateReport, MigrateError> {
        self.run_with(opts, now_ms, cancel, None).await
    }

    pub async fn run(
        &self,
        opts: &MigrateOptions,
        cancel: CancellationToken,
    ) -> Result<MigrateReport, MigrateError> {
        self.run_with(opts, NOW, cancel, None).await
    }

    pub async fn run_with(
        &self,
        opts: &MigrateOptions,
        now_ms: u64,
        cancel: CancellationToken,
        paths: Option<&dyn MigratePaths>,
    ) -> Result<MigrateReport, MigrateError> {
        let request = MigrateRequest {
            pool_name: "test-pool",
            pool_dir: self.pool_dir(),
            fleet: Arc::clone(&self.fleet),
            placement: Arc::clone(&self.placement),
            policy: self.policy.clone(),
            limits: self.limits.clone(),
            chain_key: MacKey::derive(&self.secret),
            dedup_key: self.dedup_key,
            paths,
        };
        migrate_v2(request, opts, now_ms, cancel).await
    }

    /// Open a catalog at `path` as the migrated format.
    pub fn open_catalog(&self, path: &Path) -> PoolCatalog {
        PoolCatalog::open(
            path,
            PoolMeta {
                name: "test-pool".to_owned(),
                format_version: 3,
            },
            NOW,
        )
        .unwrap()
    }

    /// Open `catalog.db` after a completed migration (now the v3 file).
    pub fn open_migrated(&self) -> PoolCatalog {
        self.open_catalog(&self.pool_dir().join("catalog.db"))
    }

    pub fn member_handle(&self, member: &str) -> Arc<FakeMember> {
        self.fake.handle(member)
    }

    pub fn member_object(&self, member: &str, key: &str) -> Option<Bytes> {
        self.fake.handle(member).object(key)
    }

    /// Read a committed v3 file back through the real piece reader.
    pub async fn read_v3_file(&self, catalog: &PoolCatalog, file_key: &str) -> Vec<u8> {
        let chunks = catalog
            .read_with(|conn| -> Result<Vec<_>, CatalogError> {
                let row = file_get(conn, file_key)?.expect("file row exists");
                assert!(row.generation >= 1);
                let refs = refs_of_generation(conn, file_key, row.generation)?;
                let mut out = Vec::new();
                for reference in refs {
                    let chunk = chunk_get(conn, &reference.chunk_id)?.expect("chunk row exists");
                    let pieces = pieces_of_chunk(conn, &reference.chunk_id)?;
                    out.push((chunk, pieces));
                }
                Ok(out)
            })
            .unwrap();
        let fleet: Arc<dyn ReadMembers> = self.fleet.clone();
        let reader = PieceReader::new(fleet, Arc::new(BlockCache::new(1 << 20)), 2);
        let health = fleet_health_map(&self.fleet);
        let mut bytes = Vec::new();
        for (chunk, pieces) in &chunks {
            let data = reader
                .read_chunk(chunk, pieces, &health, None, CancellationToken::new())
                .await
                .unwrap();
            bytes.extend_from_slice(&data);
        }
        bytes
    }

    pub fn count(&self, catalog: &PoolCatalog, sql: &str) -> i64 {
        catalog
            .read_with(|conn| -> Result<i64, CatalogError> {
                Ok(conn.query_row(sql, [], |row| row.get(0))?)
            })
            .unwrap()
    }
}

/// A simple resolver for protection-rule tests: one prefix directory.
pub struct PrefixPaths {
    pub prefix: &'static str,
}

impl MigratePaths for PrefixPaths {
    fn logical_path(&self, file_key: &str) -> Option<String> {
        if !file_key.ends_with(".mkv") {
            return None;
        }
        let name = file_key.rsplit('/').next()?;
        Some(format!("{}{name}", self.prefix))
    }
}

/// Helper for tests that want to read one physical key under a member.
pub fn object_key(raw: &str) -> ObjectKey {
    ObjectKey::new(raw.to_owned()).unwrap()
}

/// `cat_chunk_id` helper for tests that assert catalog rows directly.
pub fn cat_id(hex: &str) -> CatChunkId {
    CatChunkId::parse(hex).unwrap()
}
