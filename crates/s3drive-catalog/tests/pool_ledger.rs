//! The chunk capacity ledger through its public surface: the arithmetic of
//! `reserve` (same `free_of` the status line and admission make), release paths,
//! the lease and its sweep, the `indexed_used` hook with piece-derived
//! reconciliation, and thirty-two writers racing for one member's room.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::Path;
use std::sync::{Arc, Barrier};

use rusqlite::{Connection, params};
use s3drive_capacity::{
    CapacityPolicy, MemberCapacity, MemberId, PoolLimits, ReportedUsage, UsageSource, free_of,
};
use s3drive_catalog::pool::ledger::{
    LedgerError, MemberCapacityRow, MemberLimit, MemberReconciliation, NewReservation,
    RESERVATION_TTL_MS, ReservationId, adjust_indexed, expire, expire_older_than, link_reservation,
    member_capacities, piece_bytes_for, reconcile, release, release_for_chunk, release_for_piece,
    reservation_get, reserve, touch,
};
use s3drive_catalog::pool::model::{ChunkEncoding, ChunkId};
use s3drive_catalog::pool::{PoolCatalog, PoolMeta};
use s3drive_testkit::TestDir;

const NOW: u64 = 1_700_000_000_000;
const PLENTY: u64 = 1 << 40;
const CHUNK_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const CHUNK_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

struct Fixture {
    catalog: PoolCatalog,
    path: std::path::PathBuf,
    _dir: TestDir,
}

impl Fixture {
    fn new(tag: &str) -> Self {
        let dir = TestDir::new(tag);
        let path = dir.join("catalog.db");
        let catalog = PoolCatalog::open(&path, PoolMeta::new("pool"), NOW).unwrap();
        let fixture = Self {
            catalog,
            path,
            _dir: dir,
        };
        fixture.add_member("aws");
        fixture
    }

    fn add_member(&self, id: &str) {
        let conn = Connection::open(&self.path).unwrap();
        conn.execute(
            "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode, weight,
                 capacity_limit, failure_domain, health, lifecycle, health_at_ms, added_at_ms,
                 detached_at_ms)
             VALUES (?1, 's3', ?2, 'eu-west-1', 'pool', 'data', 'managed', 1, NULL,
                 'provider:aws', 'healthy', 'attached', NULL, 10, NULL)",
            params![id, format!("https://{id}.example")],
        )
        .unwrap();
    }

    fn exec(&self, sql: &str, params: impl rusqlite::Params) {
        let conn = Connection::open(&self.path).unwrap();
        conn.execute(sql, params).unwrap();
    }
}

fn chunk(text: &str) -> ChunkId {
    ChunkId::parse(text).unwrap()
}

fn plenty() -> MemberLimit {
    MemberLimit::of(PLENTY)
}

fn claim<'a>(member: &'a str, chunk_id: &'a ChunkId, bytes: u64) -> NewReservation<'a> {
    NewReservation {
        member_id: member,
        chunk_id,
        piece_index: 0,
        bytes,
        owner: None,
    }
}

fn set_capacity(path: &Path, id: &str, indexed: u64, reported: Option<u64>, floor: u64) {
    let conn = Connection::open(path).unwrap();
    conn.execute(
        "INSERT INTO capacity(member_id, indexed_used, reported_used, reported_at_ms,
             reserve_floor)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(member_id) DO UPDATE SET indexed_used = excluded.indexed_used,
             reported_used = excluded.reported_used, reserve_floor = excluded.reserve_floor",
        params![
            id,
            i64::try_from(indexed).unwrap(),
            reported.map(|value| i64::try_from(value).unwrap()),
            reported.map(|_| 42_i64),
            i64::try_from(floor).unwrap()
        ],
    )
    .unwrap();
}

fn reserve_with_retry(
    catalog: &mut PoolCatalog,
    new: NewReservation<'_>,
    limit: MemberLimit,
    now_ms: u64,
) -> Result<ReservationId, LedgerError> {
    let mut attempts = 0;
    loop {
        match catalog.write_immediate(|tx| reserve(tx, new, limit, now_ms)) {
            Err(error) if error.is_transient() && attempts < 16 => {
                attempts += 1;
                std::thread::yield_now();
            }
            other => return other,
        }
    }
}

#[test]
fn a_claim_that_fits_is_taken_and_the_next_one_is_refused_with_the_numbers() {
    let mut f = Fixture::new("pool-ledger-fit");
    let chunk_a = chunk(CHUNK_A);
    let id = f
        .catalog
        .write_immediate(|tx| {
            reserve(
                tx,
                NewReservation {
                    member_id: "aws",
                    chunk_id: &chunk_a,
                    piece_index: 2,
                    bytes: 125,
                    owner: Some(7),
                },
                MemberLimit::of(1_000),
                NOW,
            )
        })
        .unwrap();
    assert_eq!(id.as_str().len(), 36);
    assert_eq!(id, ReservationId::parse(id.as_str()).unwrap());

    // the row carries the chunk columns and an empty v2 object_key
    let row = f
        .catalog
        .read(|conn| reservation_get(conn, &id))
        .unwrap()
        .unwrap();
    assert_eq!(row.member_id, "aws");
    assert_eq!(row.chunk_id.as_str(), CHUNK_A);
    assert_eq!(row.piece_index, 2);
    assert_eq!(row.seq, Some(7));
    assert_eq!(row.bytes, 125);
    assert_eq!(row.object_key, "");
    assert_eq!(row.created_at_ms, NOW);
    assert_eq!(row.touched_at_ms, NOW);

    let refused = f
        .catalog
        .write_immediate(|tx| {
            reserve(
                tx,
                claim("aws", &chunk(chunk_b_str()), 900),
                MemberLimit::of(1_000),
                NOW,
            )
        })
        .unwrap_err();
    assert!(!refused.is_transient(), "NoRoom is a verdict, not a lock");
    match refused {
        LedgerError::NoRoom { member, need, free } => {
            assert_eq!(member, "aws");
            assert_eq!(need, 900);
            assert_eq!(free, 875);
        }
        other => panic!("expected NoRoom, got {other:?}"),
    }

    let capacities = f.catalog.read(member_capacities).unwrap();
    assert_eq!(capacities.len(), 1);
    assert_eq!(capacities[0].reserved_bytes, 125);
    assert_eq!(capacities[0].pending_uploads, 0);
}

fn chunk_b_str() -> &'static str {
    CHUNK_B
}

#[test]
fn the_room_is_total_minus_indexed_minus_floor_minus_reserved() {
    let mut f = Fixture::new("pool-ledger-arithmetic");
    set_capacity(&f.path, "aws", 200, None, 100);
    // an old-style reservation row on the same member still shares the budget
    f.exec(
        "INSERT INTO reservations(id, member_id, object_key, seq, bytes, created_at_ms,
             touched_at_ms)
         VALUES ('6f9619ff-8b86-4d01-b42d-00cf4fc964ff', 'aws', 'ns/old.txt', NULL, 50, 0, 0)",
        [],
    );

    // 1000 - 200 indexed - 100 kept free - 50 reserved = 650
    let refused = f
        .catalog
        .write_immediate(|tx| {
            reserve(
                tx,
                claim("aws", &chunk(CHUNK_A), 651),
                MemberLimit::of(1_000),
                NOW,
            )
        })
        .unwrap_err();
    assert!(matches!(refused, LedgerError::NoRoom { free: 650, .. }));

    f.catalog
        .write_immediate(|tx| {
            reserve(
                tx,
                claim("aws", &chunk(CHUNK_A), 650),
                MemberLimit::of(1_000),
                NOW,
            )
        })
        .unwrap();
    let capacities = f.catalog.read(member_capacities).unwrap();
    assert_eq!(capacities[0].reserved_bytes, 700);
}

#[test]
fn the_room_takes_the_larger_used_number_and_never_their_sum() {
    let mut f = Fixture::new("pool-ledger-used");
    set_capacity(&f.path, "aws", 100, Some(400), 0);
    let chunk_a = chunk(CHUNK_A);
    f.catalog
        .write_immediate(|tx| reserve(tx, claim("aws", &chunk_a, 600), MemberLimit::of(1_000), NOW))
        .unwrap();
    let refused = f
        .catalog
        .write_immediate(|tx| reserve(tx, claim("aws", &chunk_a, 1), MemberLimit::of(1_000), NOW))
        .unwrap_err();
    assert!(matches!(refused, LedgerError::NoRoom { free: 0, .. }));
}

#[test]
fn the_ledger_refuses_with_the_number_the_capacity_arithmetic_computes() {
    const TOTAL: u64 = 1_000;
    const POOL_RESERVE: u64 = 300;

    let mut f = Fixture::new("pool-ledger-agrees");
    set_capacity(&f.path, "aws", 200, Some(400), 100);
    let chunk_a = chunk(CHUNK_A);
    f.catalog
        .write_immediate(|tx| reserve(tx, claim("aws", &chunk_a, 70), MemberLimit::of(TOTAL), NOW))
        .unwrap();

    // the same facts in the capacity crate's shape, assembled by hand so this is
    // an agreement with the arithmetic, not with this crate's own reader
    let facts = MemberCapacity {
        limit: Some(TOTAL),
        indexed_used: 200,
        reported_usage: Some(ReportedUsage {
            value: 400,
            source: UsageSource::ProviderMetrics,
            at_ms: 42,
        }),
        reserved: 70,
        pending_uploads: 0,
        reserve_floor: 100,
        ..MemberCapacity::new(MemberId::new("aws").unwrap())
    };
    let limits = PoolLimits::new(CapacityPolicy::quota()).with_reserve(POOL_RESERVE);
    // 1000 - max(200, 400) - 70 - max(100, 300) = 230
    let expected = free_of(&facts, &limits);
    assert_eq!(expected, 230);

    let rows = f.catalog.read(member_capacities).unwrap();
    let mut read_back = rows[0].as_capacity().unwrap();
    read_back.limit = Some(TOTAL);
    assert_eq!(free_of(&read_back, &limits), expected);

    let refused = f
        .catalog
        .write_immediate(|tx| {
            reserve(
                tx,
                claim("aws", &chunk_a, expected + 1),
                MemberLimit::of(TOTAL).with_reserve(POOL_RESERVE),
                NOW,
            )
        })
        .unwrap_err();
    match refused {
        LedgerError::NoRoom {
            member,
            need,
            free: reported,
        } => {
            assert_eq!(member, "aws");
            assert_eq!(need, expected + 1);
            assert_eq!(reported, expected);
        }
        other => panic!("expected NoRoom, got {other:?}"),
    }

    f.catalog
        .write_immediate(|tx| {
            reserve(
                tx,
                claim("aws", &chunk_a, expected),
                MemberLimit::of(TOTAL).with_reserve(POOL_RESERVE),
                NOW,
            )
        })
        .unwrap();
    let refused = f
        .catalog
        .write_immediate(|tx| {
            reserve(
                tx,
                claim("aws", &chunk_a, 1),
                MemberLimit::of(TOTAL).with_reserve(POOL_RESERVE),
                NOW,
            )
        })
        .unwrap_err();
    assert!(matches!(refused, LedgerError::NoRoom { free: 0, .. }));
}

#[test]
fn a_member_that_states_no_ceiling_admits_nothing() {
    let mut f = Fixture::new("pool-ledger-no-ceiling");
    f.add_member("r2");
    let chunk_a = chunk(CHUNK_A);
    let refused = f
        .catalog
        .write_immediate(|tx| reserve(tx, claim("r2", &chunk_a, 1), MemberLimit::undeclared(), NOW))
        .unwrap_err();
    match refused {
        LedgerError::NoRoom { member, need, free } => {
            assert_eq!(member, "r2");
            assert_eq!(need, 1);
            assert_eq!(free, 0);
        }
        other => panic!("expected NoRoom, got {other:?}"),
    }
    f.catalog
        .write_immediate(|tx| reserve(tx, claim("r2", &chunk_a, 1), MemberLimit::of(1), NOW))
        .unwrap();
}

#[test]
fn release_link_and_release_by_chunk_and_piece() {
    let mut f = Fixture::new("pool-ledger-release");
    let chunk_a = chunk(CHUNK_A);
    let chunk_b = chunk(CHUNK_B);

    let id = f
        .catalog
        .write_immediate(|tx| {
            reserve(
                tx,
                claim("aws", &chunk_a, 1_000),
                MemberLimit::of(1_000),
                NOW,
            )
        })
        .unwrap();
    assert!(f.catalog.read(|conn| release(conn, &id)).unwrap());
    // idempotent: a failed write and a sweep may both release the same claim
    assert!(!f.catalog.read(|conn| release(conn, &id)).unwrap());
    assert_eq!(
        f.catalog.read(member_capacities).unwrap()[0].reserved_bytes,
        0
    );

    // link a reservation to its intent seq, then release by chunk / by piece
    let linked = f
        .catalog
        .write_immediate(|tx| {
            let id = reserve(tx, claim("aws", &chunk_a, 100), plenty(), NOW)?;
            assert!(link_reservation(tx, &id, 42)?);
            Ok::<_, LedgerError>(id)
        })
        .unwrap();
    let row = f
        .catalog
        .read(|conn| reservation_get(conn, &linked))
        .unwrap()
        .unwrap();
    assert_eq!(row.seq, Some(42));

    let second = f
        .catalog
        .write_immediate(|tx| {
            reserve(
                tx,
                NewReservation {
                    member_id: "aws",
                    chunk_id: &chunk_a,
                    piece_index: 1,
                    bytes: 200,
                    owner: None,
                },
                plenty(),
                NOW,
            )
        })
        .unwrap();
    f.catalog
        .write_immediate(|tx| {
            reserve(tx, claim("aws", &chunk_b, 300), plenty(), NOW)?;
            Ok::<_, LedgerError>(())
        })
        .unwrap();

    // release by piece: one exact (chunk, piece, member) claim
    assert_eq!(
        f.catalog
            .read(|conn| release_for_piece(conn, &chunk_a, 1, "aws"))
            .unwrap(),
        1
    );
    assert!(
        f.catalog
            .read(|conn| reservation_get(conn, &second))
            .unwrap()
            .is_none()
    );

    // release by chunk: every claim on CHUNK_A, nothing on CHUNK_B
    assert_eq!(
        f.catalog
            .read(|conn| release_for_chunk(conn, &chunk_a))
            .unwrap(),
        1
    );
    assert_eq!(
        f.catalog
            .read(|conn| release_for_chunk(conn, &chunk_a))
            .unwrap(),
        0
    );
    let capacities = f.catalog.read(member_capacities).unwrap();
    assert_eq!(capacities[0].reserved_bytes, 300);
}

#[test]
fn touching_a_claim_keeps_it_through_the_sweep() {
    let mut f = Fixture::new("pool-ledger-touch");
    let chunk_a = chunk(CHUNK_A);
    let untouched = f
        .catalog
        .write_immediate(|tx| reserve(tx, claim("aws", &chunk_a, 300), plenty(), NOW))
        .unwrap();
    let long_upload = f
        .catalog
        .write_immediate(|tx| reserve(tx, claim("aws", &chunk_a, 300), plenty(), NOW))
        .unwrap();
    assert!(
        f.catalog
            .read(|conn| touch(conn, &long_upload, NOW + RESERVATION_TTL_MS / 2))
            .unwrap()
    );
    // touch never moves a stamp backwards
    assert!(
        f.catalog
            .read(|conn| touch(conn, &long_upload, NOW))
            .unwrap()
    );
    let row = f
        .catalog
        .read(|conn| reservation_get(conn, &long_upload))
        .unwrap()
        .unwrap();
    assert_eq!(row.touched_at_ms, NOW + RESERVATION_TTL_MS / 2);

    // exactly one grace later the untouched stamp is not yet "in the past"
    assert_eq!(
        f.catalog
            .read(|conn| expire(conn, NOW + RESERVATION_TTL_MS))
            .unwrap(),
        0
    );
    assert_eq!(
        f.catalog
            .read(|conn| expire(conn, NOW + RESERVATION_TTL_MS + 1))
            .unwrap(),
        1
    );
    assert!(!f.catalog.read(|conn| touch(conn, &untouched, NOW)).unwrap());
    assert_eq!(
        f.catalog.read(member_capacities).unwrap()[0].reserved_bytes,
        300
    );

    let after_its_own_grace = NOW + RESERVATION_TTL_MS / 2 + RESERVATION_TTL_MS + 1;
    assert_eq!(
        f.catalog
            .read(|conn| expire(conn, after_its_own_grace))
            .unwrap(),
        1
    );
    assert_eq!(
        f.catalog.read(member_capacities).unwrap()[0].reserved_bytes,
        0
    );

    // the cutoff primitive takes a caller-chosen grace
    let cut = f
        .catalog
        .write_immediate(|tx| reserve(tx, claim("aws", &chunk_a, 10), plenty(), NOW))
        .unwrap();
    assert_eq!(
        f.catalog.read(|conn| expire_older_than(conn, NOW)).unwrap(),
        0
    );
    assert_eq!(
        f.catalog
            .read(|conn| expire_older_than(conn, NOW + 1))
            .unwrap(),
        1
    );
    assert!(
        f.catalog
            .read(|conn| reservation_get(conn, &cut))
            .unwrap()
            .is_none()
    );
}

#[test]
fn a_stamp_in_the_future_survives_the_sweep() {
    let mut f = Fixture::new("pool-ledger-future");
    let chunk_a = chunk(CHUNK_A);
    let id = f
        .catalog
        .write_immediate(|tx| reserve(tx, claim("aws", &chunk_a, 500), plenty(), NOW))
        .unwrap();
    f.catalog
        .read(|conn| touch(conn, &id, NOW + 10 * RESERVATION_TTL_MS))
        .unwrap();
    assert_eq!(
        f.catalog
            .read(|conn| expire(conn, NOW + RESERVATION_TTL_MS + 1))
            .unwrap(),
        0
    );
    assert_eq!(
        f.catalog
            .read(|conn| expire(conn, NOW + 9 * RESERVATION_TTL_MS))
            .unwrap(),
        0
    );
    assert_eq!(
        f.catalog.read(member_capacities).unwrap()[0].reserved_bytes,
        500
    );
}

#[test]
fn a_clock_younger_than_the_grace_releases_nothing() {
    let mut f = Fixture::new("pool-ledger-early-clock");
    let chunk_a = chunk(CHUNK_A);
    f.catalog
        .write_immediate(|tx| reserve(tx, claim("aws", &chunk_a, 500), plenty(), 1_000))
        .unwrap();
    assert_eq!(f.catalog.read(|conn| expire(conn, 1_000)).unwrap(), 0);
    assert_eq!(
        f.catalog
            .read(|conn| expire(conn, RESERVATION_TTL_MS / 2))
            .unwrap(),
        0
    );
    assert_eq!(
        f.catalog.read(member_capacities).unwrap()[0].reserved_bytes,
        500
    );
}

#[test]
fn indexed_used_moves_and_refuses_to_go_negative() {
    let f = Fixture::new("pool-ledger-indexed");
    assert_eq!(
        f.catalog
            .read(|conn| adjust_indexed(conn, "aws", 500))
            .unwrap(),
        500
    );
    assert_eq!(
        f.catalog
            .read(|conn| adjust_indexed(conn, "aws", -200))
            .unwrap(),
        300
    );
    assert_eq!(
        f.catalog
            .read(|conn| adjust_indexed(conn, "aws", 0))
            .unwrap(),
        300
    );

    let refused = f
        .catalog
        .read(|conn| adjust_indexed(conn, "aws", -301))
        .unwrap_err();
    match refused {
        s3drive_catalog::pool::FederationError::CorruptRow { table, reason, .. } => {
            assert_eq!(table, "capacity");
            assert!(reason.contains("would go negative"), "{reason}");
            assert!(reason.contains("300 -301"), "{reason}");
        }
        other => panic!("expected CorruptRow, got {other:?}"),
    }
    assert_eq!(
        f.catalog.read(member_capacities).unwrap()[0].indexed_used,
        300
    );

    let unknown = f
        .catalog
        .read(|conn| adjust_indexed(conn, "nowhere", 1))
        .unwrap_err();
    assert!(
        matches!(
            unknown,
            s3drive_catalog::pool::FederationError::UnknownMember { .. }
        ),
        "{unknown:?}"
    );
}

#[test]
fn reserve_refuses_zero_bytes_bad_piece_index_and_unknown_member() {
    let mut f = Fixture::new("pool-ledger-bad-input");
    let chunk_a = chunk(CHUNK_A);
    let refused = f
        .catalog
        .write_immediate(|tx| reserve(tx, claim("aws", &chunk_a, 0), plenty(), NOW))
        .unwrap_err();
    assert!(matches!(refused, LedgerError::ZeroBytes));

    let refused = f
        .catalog
        .write_immediate(|tx| {
            reserve(
                tx,
                NewReservation {
                    member_id: "aws",
                    chunk_id: &chunk_a,
                    piece_index: 6,
                    bytes: 10,
                    owner: None,
                },
                plenty(),
                NOW,
            )
        })
        .unwrap_err();
    assert!(matches!(
        refused,
        LedgerError::InvalidPieceIndex {
            piece_index: 6,
            max: 5
        }
    ));

    let refused = f
        .catalog
        .write_immediate(|tx| reserve(tx, claim("nowhere", &chunk_a, 1), plenty(), NOW))
        .unwrap_err();
    assert!(matches!(refused, LedgerError::UnknownMember { member } if member == "nowhere"));

    // refused claims left no rows
    assert_eq!(
        f.catalog.read(member_capacities).unwrap()[0].reserved_bytes,
        0
    );
}

#[test]
fn member_capacities_reports_held_promised_and_reported_per_member() {
    let mut f = Fixture::new("pool-ledger-capacities");
    f.add_member("r2");
    set_capacity(&f.path, "aws", 400, Some(900), 100);
    let chunk_a = chunk(CHUNK_A);
    f.catalog
        .write_immediate(|tx| reserve(tx, claim("aws", &chunk_a, 70), plenty(), NOW))
        .unwrap();
    // the v2 multipart table is not part of the chunk ledger's pending figure
    f.exec(
        "INSERT INTO multipart(upload_key, object_key, member_id, physical_key, bytes_reserved,
             started_at_ms, touched_at_ms)
         VALUES ('fed1:aws:u1', 'big.bin', 'aws', 'data/big', 50, 0, 0)",
        [],
    );

    assert_eq!(
        f.catalog.read(member_capacities).unwrap(),
        vec![
            MemberCapacityRow {
                member_id: "aws".to_owned(),
                indexed_used: 400,
                reserved_bytes: 70,
                pending_uploads: 0,
                reported_used: Some(900),
                reported_at_ms: Some(42),
                reported_source: "none".to_owned(),
                reserve_floor: 100,
            },
            MemberCapacityRow {
                member_id: "r2".to_owned(),
                indexed_used: 0,
                reserved_bytes: 0,
                pending_uploads: 0,
                reported_used: None,
                reported_at_ms: None,
                reported_source: "none".to_owned(),
                reserve_floor: 0,
            },
        ]
    );
}

#[test]
fn reconcile_derives_indexed_used_from_the_piece_rows() {
    let f = Fixture::new("pool-ledger-reconcile");
    f.add_member("r2");
    let digest = vec![0u8; 32];
    // a raw chunk of 100 bytes with one piece on aws
    f.exec(
        "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size, block_digests,
             ready, created_at_ms)
         VALUES (?1, 100, 'sha256:AAAA', 'raw', 1, 1048576, ?2, 1, 10)",
        params![CHUNK_A, digest],
    );
    f.exec(
        "INSERT INTO chunk_pieces(chunk_id, piece_index, role, member_id, physical_key,
             key_digest, endpoint_fingerprint, checksum, state, written_at_ms)
         VALUES (?1, 0, 'primary', 'aws', 's3drive/chunks/r/aa/x', 'blake3:cc', 'sha256:dd',
             'sha256:AAAA', 'present', 10)",
        params![CHUNK_A],
    );
    // an ec-4-2 chunk of 10 bytes: shard size = ceil(10/4) rounded to even = 4,
    // two shards of it on aws and one on r2
    assert_eq!(piece_bytes_for(10, ChunkEncoding::Ec42).unwrap(), 4);
    assert_eq!(piece_bytes_for(9, ChunkEncoding::Ec42).unwrap(), 4);
    assert_eq!(piece_bytes_for(100, ChunkEncoding::Raw).unwrap(), 100);
    f.exec(
        "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size, block_digests,
             ready, created_at_ms)
         VALUES (?1, 10, 'sha256:BBBB', 'ec-4-2', 1, 1048576, ?2, 1, 10)",
        params![CHUNK_B, digest],
    );
    for (index, member) in [(0_i64, "aws"), (1, "aws"), (2, "r2")] {
        f.exec(
            "INSERT INTO chunk_pieces(chunk_id, piece_index, role, member_id, physical_key,
                 key_digest, endpoint_fingerprint, checksum, state, written_at_ms)
             VALUES (?1, ?2, 'shard', ?3, ?4, 'blake3:cc', 'sha256:dd', 'sha256:BBBB', 'present',
                 10)",
            params![
                CHUNK_B,
                index,
                member,
                format!("s3drive/chunks/e/bb/x/{index}")
            ],
        );
    }

    // the piece side did its job: aws holds 100 + 4 + 4 = 108, r2 holds 4
    assert_eq!(
        f.catalog
            .read(|conn| adjust_indexed(conn, "aws", 100 + 4 + 4))
            .unwrap(),
        108
    );
    assert_eq!(
        f.catalog
            .read(|conn| adjust_indexed(conn, "r2", 4))
            .unwrap(),
        4
    );
    let report = f.catalog.read(reconcile).unwrap();
    assert!(report.is_clean(), "{report:?}");
    assert_eq!(report.drifted().count(), 0);
    assert_eq!(
        report.members,
        vec![
            MemberReconciliation {
                member_id: "aws".to_owned(),
                stored: 108,
                derived: 108,
                drift: 0,
            },
            MemberReconciliation {
                member_id: "r2".to_owned(),
                stored: 4,
                derived: 4,
                drift: 0,
            },
        ]
    );

    // somebody clamped instead of refusing: the drift is reported, not repaired
    set_capacity(&f.path, "aws", 50, None, 0);
    let report = f.catalog.read(reconcile).unwrap();
    assert!(!report.is_clean());
    assert_eq!(report.drifted().count(), 1);
    assert_eq!(
        report.members[0],
        MemberReconciliation {
            member_id: "aws".to_owned(),
            stored: 50,
            derived: 108,
            drift: 58,
        }
    );
}

#[test]
fn a_reservation_id_from_outside_has_to_be_a_uuid4() {
    assert!(ReservationId::parse("6f9619ff-8b86-4d01-b42d-00cf4fc964ff").is_ok());
    let refused = ReservationId::parse("not-an-id").unwrap_err();
    match refused {
        LedgerError::Catalog(s3drive_catalog::pool::FederationError::InvalidKey {
            field, ..
        }) => assert_eq!(field, "reservation id"),
        other => panic!("expected InvalidKey, got {other:?}"),
    }
    assert!(ReservationId::parse("6f9619ff-8b86-1d01-b42d-00cf4fc964ff").is_err());
}

#[test]
fn thirty_two_writers_on_one_member_never_exceed_the_limit() {
    const WRITERS: usize = 32;
    const SLICE: u64 = 125;
    const TOTAL: u64 = 1_000;

    let mut f = Fixture::new("pool-ledger-race");
    let mut catalogs: Vec<PoolCatalog> = (0..WRITERS)
        .map(|_| PoolCatalog::open(&f.path, PoolMeta::new("pool"), NOW).unwrap())
        .collect();
    let barrier = Arc::new(Barrier::new(WRITERS));

    let handles: Vec<_> = (0..WRITERS)
        .map(|index| {
            let mut catalog = catalogs.pop().unwrap();
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                let chunk_id = ChunkId::parse(&format!("{index:064x}")).unwrap();
                let new = NewReservation {
                    member_id: "aws",
                    chunk_id: &chunk_id,
                    piece_index: 0,
                    bytes: SLICE,
                    owner: None,
                };
                barrier.wait();
                reserve_with_retry(&mut catalog, new, MemberLimit::of(TOTAL), NOW)
            })
        })
        .collect();

    let mut taken = 0_u32;
    let mut refused = 0_u32;
    for handle in handles {
        match handle.join().unwrap() {
            Ok(_) => taken += 1,
            Err(LedgerError::NoRoom { member, need, free }) => {
                assert_eq!(member, "aws");
                assert_eq!(need, SLICE);
                assert_eq!(free, 0);
                refused += 1;
            }
            Err(other) => panic!("unexpected failure: {other:?}"),
        }
    }
    assert_eq!(taken, 8);
    assert_eq!(refused, WRITERS as u32 - 8);

    let capacities = f.catalog.read(member_capacities).unwrap();
    assert_eq!(capacities[0].reserved_bytes, u64::from(taken) * SLICE);
    assert_eq!(capacities[0].reserved_bytes, TOTAL);
    let refused = f
        .catalog
        .write_immediate(|tx| {
            reserve(
                tx,
                claim("aws", &chunk(CHUNK_A), 1),
                MemberLimit::of(TOTAL),
                NOW,
            )
        })
        .unwrap_err();
    assert!(matches!(refused, LedgerError::NoRoom { free: 0, .. }));
}

#[test]
fn a_refused_transaction_rolls_the_reservation_back() {
    let mut f = Fixture::new("pool-ledger-rollback");
    let chunk_a = chunk(CHUNK_A);
    let refused = f.catalog.write_immediate(|tx| {
        reserve(tx, claim("aws", &chunk_a, 10), plenty(), NOW)?;
        Err::<(), LedgerError>(LedgerError::ZeroBytes)
    });
    assert!(refused.is_err());
    assert_eq!(
        f.catalog.read(member_capacities).unwrap()[0].reserved_bytes,
        0
    );
}
