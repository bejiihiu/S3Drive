//! Row mapping through the public surface: every table's stored shape comes back
//! as the row struct that describes it, and a value this build cannot interpret
//! is a `CorruptRow` that names the table instead of a bare sqlite error.
//!
//! The rows are written with plain sqlite from a second connection on the same
//! file — which also proves the file is readable while the catalog holds it open
//! (that is what WAL is for, and what a CLI reading a mounted pool's catalog
//! depends on).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use rusqlite::Connection;
use s3drive_catalog::federation::{
    CapacityRow, Checksum, DailyCounterRow, FederationError, JournalOp, JournalRow, JournalState,
    LocationRole, LocationRow, LocationState, MemberRow, MultipartRow, ObjectOrigin, ObjectRow,
    ObjectState, PlacementCounterRow, PoolCatalog, PoolMeta, PoolStateRow, ReservationRow,
    validate_key, validate_member_id,
};
use s3drive_testkit::TestDir;

/// One catalog on a file of its own, plus a second connection that plays the
/// part of a CLI reading the same file.
///
/// `dir` is the last field on purpose: fields drop in declaration order, so the
/// tree goes away only after both connections are closed. It is never read — its
/// whole job is to outlive them.
struct Fixture {
    catalog: PoolCatalog,
    reader: Connection,
    _dir: TestDir,
}

impl Fixture {
    fn new(tag: &str) -> Self {
        let dir = TestDir::new(tag);
        let path = dir.join("catalog.db");
        let catalog =
            PoolCatalog::open(&path, PoolMeta::new("test-pool"), 1_700_000_000_000).unwrap();
        let reader = Connection::open(&path).unwrap();
        Self {
            catalog,
            reader,
            _dir: dir,
        }
    }

    /// A member row, written raw on purpose.
    ///
    /// This file is about the row mappers — `MemberRow::from_row` and its siblings read
    /// exactly the shape the schema stores, including `health_at_ms` and the timestamps a
    /// sync would fill in differently. Every other fixture registers members through
    /// `sync_members`, the way the product does.
    fn member(&self) {
        self.reader
            .execute(
                "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode, weight,
                     capacity_limit, failure_domain, health, lifecycle, health_at_ms,
                     added_at_ms, detached_at_ms)
                 VALUES ('aws.primary-1', 's3', 'https://s3.example', 'eu-west-1', 'pool',
                     'data', 'managed', 2, 5000, 'provider:aws', 'healthy', 'attached',
                     1700000000100, 1700000000200, NULL)",
                [],
            )
            .unwrap();
    }

    fn object(&self) {
        self.reader
            .execute(
                "INSERT INTO objects(key, size, version, checksum, content_type, created_at_ms,
                     modified_at_ms, state, deleted_at_ms, copies_expected, origin)
                 VALUES ('ns/file.txt', 42, 3, 'sha256:abc123', 'text/plain', 10, 20,
                     'live', NULL, 2, 'created')",
                [],
            )
            .unwrap();
    }
}

/// One row of a statement, mapped through the row struct that owns it.
///
/// `Connection::query_row` insists on `rusqlite::Result`, and the row structs
/// deliberately return this crate's error, so the tests keep the mapping honest
/// through one small shim instead of softening the mapping.
fn read<T>(
    conn: &Connection,
    sql: &str,
    from: fn(&rusqlite::Row<'_>) -> Result<T, FederationError>,
) -> Result<T, FederationError> {
    let mut statement = conn.prepare(sql)?;
    let mut rows = statement.query([])?;
    match rows.next()? {
        Some(row) => from(row),
        None => panic!("no row for {sql}"),
    }
}

#[test]
fn pool_state_round_trips() {
    let fixture = Fixture::new("rows-pool-state");
    let row = read(
        &fixture.reader,
        "SELECT * FROM pool_state WHERE id = 1",
        PoolStateRow::from_row,
    )
    .unwrap();
    assert_eq!(row.id, 1);
    assert_eq!(row.name, "test-pool");
    assert_eq!(row.epoch, fixture.catalog.epoch());
    assert!(!row.epoch.is_empty());
    assert_eq!(row.seq, 0);
    assert_eq!(row.format_version, 1);
    assert_eq!(row.membership_epoch, 1);
    assert_eq!(row.created_at_ms, 1_700_000_000_000);
    assert_eq!(row.updated_at_ms, 1_700_000_000_000);
}

#[test]
fn member_round_trips() {
    let fixture = Fixture::new("rows-member");
    fixture.member();
    let row = read(
        &fixture.reader,
        "SELECT * FROM members WHERE id = 'aws.primary-1'",
        MemberRow::from_row,
    )
    .unwrap();
    assert_eq!(row.id, "aws.primary-1");
    assert_eq!(row.provider, "s3");
    assert_eq!(row.endpoint, "https://s3.example");
    assert_eq!(row.region, "eu-west-1");
    assert_eq!(row.bucket, "pool");
    assert_eq!(row.prefix, "data");
    assert_eq!(row.mode, "managed");
    assert_eq!(row.weight, 2);
    assert_eq!(row.capacity_limit, Some(5000));
    assert_eq!(row.failure_domain, "provider:aws");
    assert_eq!(row.health, "healthy");
    assert_eq!(row.lifecycle, "attached");
    assert_eq!(row.health_at_ms, Some(1_700_000_000_100));
    assert_eq!(row.added_at_ms, 1_700_000_000_200);
    assert_eq!(row.detached_at_ms, None);
    row.validate().unwrap();
}

#[test]
fn object_round_trips() {
    let fixture = Fixture::new("rows-object");
    fixture.member();
    fixture.object();
    let row = read(
        &fixture.reader,
        "SELECT * FROM objects WHERE key = 'ns/file.txt'",
        ObjectRow::from_row,
    )
    .unwrap();
    assert_eq!(row.key, "ns/file.txt");
    assert_eq!(row.size, 42);
    assert_eq!(row.version, 3);
    assert_eq!(
        row.checksum,
        Some(Checksum::parse("sha256:abc123").unwrap())
    );
    assert_eq!(row.content_type.as_deref(), Some("text/plain"));
    assert_eq!(row.created_at_ms, 10);
    assert_eq!(row.modified_at_ms, 20);
    assert_eq!(row.state, ObjectState::Live);
    assert!(!row.is_deleted());
    assert_eq!(row.deleted_at_ms, None);
    assert_eq!(row.copies_expected, 2);
    assert_eq!(row.origin, ObjectOrigin::Created);
}

#[test]
fn a_tombstone_round_trips_as_deleted() {
    let fixture = Fixture::new("rows-tombstone");
    fixture.member();
    fixture.object();
    fixture
        .reader
        .execute(
            "UPDATE objects SET state = 'deleted', deleted_at_ms = 99 WHERE key = 'ns/file.txt'",
            [],
        )
        .unwrap();
    let row = read(
        &fixture.reader,
        "SELECT * FROM objects WHERE key = 'ns/file.txt'",
        ObjectRow::from_row,
    )
    .unwrap();
    assert_eq!(row.state, ObjectState::Deleted);
    assert!(row.is_deleted());
    assert_eq!(row.deleted_at_ms, Some(99));
}

#[test]
fn location_round_trips() {
    let fixture = Fixture::new("rows-location");
    fixture.member();
    fixture.object();
    fixture
        .reader
        .execute(
            "INSERT INTO locations(object_key, member_id, physical_key, key_digest,
                 endpoint_fingerprint, member_etag, member_size, role, state,
                 verified_at_ms, written_at_ms)
             VALUES ('ns/file.txt', 'aws.primary-1', 'data/objects/abc',
                 'blake3:5f2c0a', 'sha256:9d1e77', '\"etag\"',
                 40, 'primary', 'present', 30, 20)",
            [],
        )
        .unwrap();
    let row = read(
        &fixture.reader,
        "SELECT * FROM locations WHERE object_key = 'ns/file.txt'",
        LocationRow::from_row,
    )
    .unwrap();
    assert_eq!(row.object_key, "ns/file.txt");
    assert_eq!(row.member_id, "aws.primary-1");
    assert_eq!(row.physical_key, "data/objects/abc");
    assert_eq!(row.key_digest.as_deref(), Some("blake3:5f2c0a"));
    assert_eq!(row.endpoint_fingerprint.as_deref(), Some("sha256:9d1e77"));
    assert_eq!(row.member_etag.as_deref(), Some("\"etag\""));
    assert_eq!(row.member_size, Some(40));
    assert_eq!(row.role, LocationRole::Primary);
    assert_eq!(row.state, LocationState::Present);
    assert_eq!(row.verified_at_ms, Some(30));
    assert_eq!(row.written_at_ms, 20);
    assert_eq!(row.accounted_size(42), 40);
}

/// A key adopted by `pool import` predates the derivation, so the identity fields
/// are legitimately absent — the reader has nothing to compare and must not pretend
/// otherwise.
#[test]
fn an_imported_location_carries_no_key_digest() {
    let fixture = Fixture::new("rows-location-imported");
    fixture.member();
    fixture.object();
    fixture
        .reader
        .execute(
            "INSERT INTO locations(object_key, member_id, physical_key, role, state,
                 written_at_ms)
             VALUES ('ns/file.txt', 'aws.primary-1', 'projects/old/main.rs', 'primary',
                 'unverified', 20)",
            [],
        )
        .unwrap();
    let row = read(
        &fixture.reader,
        "SELECT * FROM locations WHERE object_key = 'ns/file.txt'",
        LocationRow::from_row,
    )
    .unwrap();
    assert_eq!(row.physical_key, "projects/old/main.rs");
    assert_eq!(row.key_digest, None);
    assert_eq!(row.endpoint_fingerprint, None);
    assert_eq!(row.member_etag, None);
    assert_eq!(row.member_size, None);
    assert_eq!(row.state, LocationState::Unverified);
}

#[test]
fn a_location_without_a_member_size_accounts_the_object_size() {
    let row = LocationRow {
        object_key: "k".to_owned(),
        member_id: "m".to_owned(),
        physical_key: "p".to_owned(),
        key_digest: None,
        endpoint_fingerprint: None,
        member_etag: None,
        member_size: None,
        role: LocationRole::Replica,
        state: LocationState::Unverified,
        verified_at_ms: None,
        written_at_ms: 0,
    };
    assert_eq!(row.accounted_size(4096), 4096);
}

#[test]
fn journal_round_trips() {
    let fixture = Fixture::new("rows-journal");
    fixture.member();
    fixture
        .reader
        .execute(
            "INSERT INTO journal(op, object_key, src_member, dst_member, src_physical,
                 dst_physical, expected_version, bytes, checksum, state, attempts,
                 created_at_ms, touched_at_ms, detail)
             VALUES ('move', 'ns/file.txt', 'aws.primary-1', 'r2.second-2', 'data/a',
                 'data/b', 3, 1024, 'sha256:def', 'pending', 1, 100, 200,
                 '{\"rule\":\"default\"}')",
            [],
        )
        .unwrap();
    let row = read(
        &fixture.reader,
        "SELECT * FROM journal",
        JournalRow::from_row,
    )
    .unwrap();
    assert_eq!(row.seq, 1);
    assert_eq!(row.op, JournalOp::Move);
    assert!(row.op.needs_dst_physical());
    assert_eq!(row.object_key, "ns/file.txt");
    assert_eq!(row.src_member.as_deref(), Some("aws.primary-1"));
    assert_eq!(row.dst_member.as_deref(), Some("r2.second-2"));
    assert_eq!(row.src_physical.as_deref(), Some("data/a"));
    assert_eq!(row.dst_physical.as_deref(), Some("data/b"));
    assert_eq!(row.expected_version, Some(3));
    assert_eq!(row.bytes, Some(1024));
    assert_eq!(row.checksum, Some(Checksum::parse("sha256:def").unwrap()));
    assert_eq!(row.state, JournalState::Pending);
    assert!(!row.state.is_terminal());
    assert_eq!(row.attempts, 1);
    assert_eq!(row.created_at_ms, 100);
    assert_eq!(row.touched_at_ms, 200);
    assert_eq!(row.detail.as_deref(), Some("{\"rule\":\"default\"}"));
}

#[test]
fn capacity_round_trips() {
    let fixture = Fixture::new("rows-capacity");
    fixture.member();
    fixture
        .reader
        .execute(
            "INSERT INTO capacity(member_id, reported_used, reported_at_ms, reported_source,
                 indexed_used, reserve_floor)
             VALUES ('aws.primary-1', 900, 1000, 'cloudwatch', 500, 64)",
            [],
        )
        .unwrap();
    let row = read(
        &fixture.reader,
        "SELECT * FROM capacity",
        CapacityRow::from_row,
    )
    .unwrap();
    assert_eq!(row.member_id, "aws.primary-1");
    assert_eq!(row.reported_used, Some(900));
    assert_eq!(row.reported_at_ms, Some(1000));
    assert_eq!(row.reported_source, "cloudwatch");
    assert_eq!(row.indexed_used, 500);
    assert_eq!(row.reserve_floor, 64);
}

#[test]
fn a_capacity_row_defaults_to_zero_and_none() {
    let fixture = Fixture::new("rows-capacity-default");
    fixture.member();
    fixture
        .reader
        .execute(
            "INSERT INTO capacity(member_id) VALUES ('aws.primary-1')",
            [],
        )
        .unwrap();
    let row = read(
        &fixture.reader,
        "SELECT * FROM capacity",
        CapacityRow::from_row,
    )
    .unwrap();
    assert_eq!(row.reported_used, None);
    assert_eq!(row.reported_at_ms, None);
    assert_eq!(row.reported_source, "none");
    assert_eq!(row.indexed_used, 0);
    assert_eq!(row.reserve_floor, 0);
}

#[test]
fn reservation_round_trips() {
    let fixture = Fixture::new("rows-reservation");
    fixture.member();
    fixture
        .reader
        .execute(
            "INSERT INTO reservations(id, member_id, object_key, seq, bytes,
                 created_at_ms, touched_at_ms)
             VALUES ('res-1', 'aws.primary-1', 'ns/file.txt', NULL, 2048, 10, 11)",
            [],
        )
        .unwrap();
    let row = read(
        &fixture.reader,
        "SELECT * FROM reservations",
        ReservationRow::from_row,
    )
    .unwrap();
    assert_eq!(row.id, "res-1");
    assert_eq!(row.member_id, "aws.primary-1");
    assert_eq!(row.object_key, "ns/file.txt");
    assert_eq!(row.seq, None);
    assert_eq!(row.bytes, 2048);
    assert_eq!(row.created_at_ms, 10);
    assert_eq!(row.touched_at_ms, 11);
}

#[test]
fn multipart_round_trips() {
    let fixture = Fixture::new("rows-multipart");
    fixture.member();
    fixture
        .reader
        .execute(
            "INSERT INTO multipart(upload_key, object_key, member_id, physical_key,
                 layout_part_size, layout_object_size, bytes_reserved, expected_version,
                 started_at_ms, touched_at_ms)
             VALUES ('fed1:aws.primary-1:raw:with:colons', 'ns/big.bin', 'aws.primary-1',
                 'data/big', 8388608, 33554432, 16777216, 4, 100, 200)",
            [],
        )
        .unwrap();
    let row = read(
        &fixture.reader,
        "SELECT * FROM multipart",
        MultipartRow::from_row,
    )
    .unwrap();
    assert_eq!(row.upload_key, "fed1:aws.primary-1:raw:with:colons");
    assert_eq!(row.object_key, "ns/big.bin");
    assert_eq!(row.member_id, "aws.primary-1");
    assert_eq!(row.physical_key, "data/big");
    assert_eq!(row.layout_part_size, Some(8 * 1024 * 1024));
    assert_eq!(row.layout_object_size, Some(32 * 1024 * 1024));
    assert_eq!(row.bytes_reserved, 16 * 1024 * 1024);
    assert_eq!(row.expected_version, Some(4));
    assert_eq!(row.started_at_ms, 100);
    assert_eq!(row.touched_at_ms, 200);
}

#[test]
fn placement_counters_round_trip() {
    let fixture = Fixture::new("rows-counters");
    fixture.member();
    fixture
        .reader
        .execute(
            "INSERT INTO placement_counters(member_id, objects, last_placed_ms)
             VALUES ('aws.primary-1', 7, 9000)",
            [],
        )
        .unwrap();
    let row = read(
        &fixture.reader,
        "SELECT * FROM placement_counters",
        PlacementCounterRow::from_row,
    )
    .unwrap();
    assert_eq!(row.member_id, "aws.primary-1");
    assert_eq!(row.objects, 7);
    assert_eq!(row.last_placed_ms, Some(9000));
}

#[test]
fn daily_counters_round_trip() {
    let fixture = Fixture::new("rows-daily");
    fixture.member();
    fixture
        .reader
        .execute(
            "INSERT INTO counters_daily(day, member_id, puts, gets, deletes, bytes_written,
                 bytes_read, physical_sampled, logical_bytes, objects)
             VALUES ('2026-12-25', 'aws.primary-1', 3, 5, 1, 300, 500, 4096, 2048, 7)",
            [],
        )
        .unwrap();
    let row = read(
        &fixture.reader,
        "SELECT * FROM counters_daily",
        DailyCounterRow::from_row,
    )
    .unwrap();
    assert_eq!(row.day, "2026-12-25");
    assert_eq!(row.member_id, "aws.primary-1");
    assert_eq!(row.puts, 3);
    assert_eq!(row.gets, 5);
    assert_eq!(row.deletes, 1);
    assert_eq!(row.bytes_written, 300);
    assert_eq!(row.bytes_read, 500);
    assert_eq!(row.physical_sampled, 4096);
    assert_eq!(row.logical_bytes, 2048);
    assert_eq!(row.objects, 7);
}

/// The two figures v2 added are what a rollup sampled; a row written by a build
/// that never stated them reads back as zeros rather than failing, because that is
/// exactly what "nobody sampled this day" means.
#[test]
fn a_daily_row_without_a_rollup_sample_reads_as_zeroes() {
    let fixture = Fixture::new("rows-daily-unsampled");
    fixture.member();
    fixture
        .reader
        .execute(
            "INSERT INTO counters_daily(day, member_id, puts) VALUES ('2026-12-25', 'aws.primary-1', 3)",
            [],
        )
        .unwrap();
    let row = read(
        &fixture.reader,
        "SELECT * FROM counters_daily",
        DailyCounterRow::from_row,
    )
    .unwrap();
    assert_eq!(row.puts, 3);
    assert_eq!(row.physical_sampled, 0);
    assert_eq!(row.logical_bytes, 0);
    assert_eq!(row.objects, 0);
}

#[test]
fn a_negative_size_is_a_corrupt_row_naming_the_table() {
    let fixture = Fixture::new("rows-negative");
    fixture
        .reader
        .execute(
            "INSERT INTO objects(key, size, version, created_at_ms, modified_at_ms, state,
                 copies_expected, origin)
             VALUES ('bad', -1, 1, 0, 0, 'live', 1, 'created')",
            [],
        )
        .unwrap();
    let error = read(
        &fixture.reader,
        "SELECT * FROM objects WHERE key = 'bad'",
        ObjectRow::from_row,
    )
    .unwrap_err();
    let text = error.to_string();
    assert!(text.contains("objects"), "{text}");
    assert!(text.contains("negative size"), "{text}");
}

#[test]
fn an_unknown_journal_state_is_a_corrupt_row() {
    // the journal has no CHECK on `state` (recovery may legitimately hand-write a
    // row while debugging), so the mapper is what refuses an unusable value
    let fixture = Fixture::new("rows-unknown-state");
    fixture
        .reader
        .execute(
            "INSERT INTO journal(op, object_key, state, created_at_ms, touched_at_ms)
             VALUES ('place', 'ns/file.txt', 'zombie', 0, 0)",
            [],
        )
        .unwrap();
    let error = read(
        &fixture.reader,
        "SELECT * FROM journal",
        JournalRow::from_row,
    )
    .unwrap_err();
    assert!(error.to_string().contains("journal"), "{error}");
    assert!(error.to_string().contains("unknown state"), "{error}");
}

#[test]
fn the_schema_itself_refuses_an_unknown_object_state() {
    // unlike the journal, `objects.state` is a CHECK: an unusable value cannot get
    // in through sqlite at all
    let fixture = Fixture::new("rows-schema-state");
    let refused = fixture.reader.execute(
        "INSERT INTO objects(key, size, version, created_at_ms, modified_at_ms, state,
             copies_expected, origin)
         VALUES ('weird', 0, 1, 0, 0, 'zombie', 1, 'created')",
        [],
    );
    let error = refused.unwrap_err();
    assert!(
        error.to_string().contains("CHECK constraint failed"),
        "{error}"
    );
}

#[test]
fn checksums_round_trip_through_the_stored_spelling() {
    let checksum = Checksum::parse("sha256:9f86d081").unwrap();
    assert_eq!(checksum.to_string(), "sha256:9f86d081");
    assert_eq!(Checksum::parse(&checksum.to_string()).unwrap(), checksum);
    // a value that itself holds a colon stays whole: split on the first one
    let composite = Checksum::parse("composite:sha256:a:b").unwrap();
    assert_eq!(composite.algorithm, "composite");
    assert_eq!(composite.value, "sha256:a:b");
}

#[test]
fn checksum_refusals_name_the_value() {
    for bad in [
        "",
        "nocolon",
        ":value",
        "SHA256:abc",
        "sha256:",
        "sha 256:abc",
        "sha256:a b",
        "sha256:a\u{0}b",
    ] {
        let error = Checksum::parse(bad).unwrap_err();
        assert!(
            matches!(error, FederationError::InvalidChecksum { .. }),
            "{bad:?} parsed as {error}"
        );
    }
    assert!(Checksum::parse("crc32c:deadbeef").is_ok());
}

#[test]
fn keys_are_validated() {
    assert!(validate_key("object key", "ns/dir/file.txt").is_ok());
    assert!(validate_key("object key", "").is_err());
    assert!(validate_key("object key", "with\u{0}nul").is_err());
    assert!(validate_key("object key", "line\nbreak").is_err());
    assert!(validate_key("object key", &"a".repeat(1025)).is_err());
    assert!(validate_key("object key", &"a".repeat(1024)).is_ok());
}

#[test]
fn a_refused_key_is_escaped_in_the_error() {
    let error = validate_key("object key", "evil\r\nfake log line").unwrap_err();
    let text = error.to_string();
    assert!(
        !text.contains('\n'),
        "the error must not carry a newline: {text}"
    );
    assert!(text.contains("\\r"), "{text}");
}

#[test]
fn member_ids_are_validated() {
    for good in ["a", "aws.primary-1", "r2_second-2", "0", &"a".repeat(32)] {
        assert!(validate_member_id(good).is_ok(), "{good:?} was refused");
    }
    for bad in [
        "",
        "Aws",
        "-leading",
        ".dot",
        "with space",
        &"a".repeat(33),
        "юникод",
    ] {
        let error = validate_member_id(bad).unwrap_err();
        assert!(
            matches!(error, FederationError::InvalidMemberId { .. }),
            "{bad:?} was accepted"
        );
    }
}

#[test]
fn a_member_prefix_cannot_be_absolute_and_an_empty_one_is_legal() {
    let mut member = MemberRow {
        id: "aws.primary-1".to_owned(),
        provider: "s3".to_owned(),
        endpoint: "https://s3.example".to_owned(),
        region: "eu-west-1".to_owned(),
        bucket: "pool".to_owned(),
        prefix: String::new(),
        mode: "managed".to_owned(),
        weight: 1,
        capacity_limit: None,
        failure_domain: "provider:aws".to_owned(),
        health: "healthy".to_owned(),
        lifecycle: "attached".to_owned(),
        health_at_ms: None,
        added_at_ms: 0,
        detached_at_ms: None,
    };
    member.validate().unwrap();
    member.prefix = "/data".to_owned();
    assert!(member.validate().is_err());
    member.prefix = "data".to_owned();
    member.id = "Bad".to_owned();
    assert!(member.validate().is_err());
}
