//! Chunk rows and piece rows through the public catalog surface: chunk
//! insert/get/ready, piece upsert/state/delete/swap, the `capacity.indexed_used`
//! delta computed from the rows in the same transaction, shape refusals and a
//! two-connection concurrency smoke.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::PathBuf;
use std::sync::mpsc;
use std::time::Duration;

use rusqlite::params;
use s3drive_catalog::pool::{
    Checksum, ChunkEncoding, ChunkId, ChunksError, FederationError, NewChunk, NewPiece, PieceRole,
    PieceState, PieceStateMark, PieceSwap, PoolCatalog, PoolMeta, chunk_get, chunk_insert,
    chunk_mark_ready, member_piece_bytes, piece_delete_confirmed, piece_mark_state,
    piece_swap_member, piece_upsert, pieces_of_chunk,
};
use s3drive_testkit::TestDir;

const BLOCK: u64 = 1_048_576;

fn hex64(tag: u8, n: u64) -> String {
    format!("{tag:02x}{n:062x}")
}

fn chunk_id(n: u64) -> ChunkId {
    ChunkId::parse(&hex64(0xaa, n)).unwrap()
}

fn checksum() -> Checksum {
    Checksum::parse("sha256:AAAA").unwrap()
}

const MEMBERS: [&str; 6] = ["aws", "gcs", "b2", "azure", "wasabi", "oss"];

struct Fixture {
    catalog: PoolCatalog,
    path: PathBuf,
    _dir: TestDir,
}

impl Fixture {
    fn new(tag: &str) -> Self {
        let dir = TestDir::new(tag);
        let path = dir.join("catalog.db");
        let mut catalog = PoolCatalog::open(&path, PoolMeta::new("test-pool"), 1_000).unwrap();
        for (index, id) in MEMBERS.into_iter().enumerate() {
            let endpoint = format!("https://{id}.example");
            let prefix = format!("data/{id}/");
            let domain = format!("domain-{index}");
            let added = 10 + index as i64;
            catalog
                .write_immediate(|tx| {
                    tx.execute(
                        "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode,
                             weight, capacity_limit, failure_domain, health, lifecycle,
                             health_at_ms, added_at_ms, detached_at_ms)
                         VALUES (?1, 's3', ?2, 'eu-west-1', 'pool', ?3, 'managed', 1, NULL, ?4,
                             'healthy', 'attached', NULL, ?5, NULL)",
                        params![id, endpoint, prefix, domain, added],
                    )?;
                    Ok::<_, FederationError>(())
                })
                .unwrap();
        }
        Self {
            catalog,
            path,
            _dir: dir,
        }
    }

    fn second(&self) -> PoolCatalog {
        PoolCatalog::open(&self.path, PoolMeta::new("test-pool"), 1_000).unwrap()
    }

    fn chunk(&mut self, chunk: NewChunk) -> Result<(), ChunksError> {
        self.catalog
            .write_immediate(|tx| chunk_insert(tx, chunk.clone()))
    }

    fn add_chunk(&mut self, n: u64, size: u64, encoding: ChunkEncoding, copies: u8) {
        self.chunk(new_chunk(n, size, encoding, copies)).unwrap();
    }

    fn upsert(&mut self, piece: NewPiece) -> Result<(), ChunksError> {
        self.catalog
            .write_immediate(|tx| piece_upsert(tx, piece.clone()))
    }

    fn add_piece(&mut self, piece: NewPiece) {
        self.upsert(piece).unwrap();
    }

    /// `capacity.indexed_used` as stored for one member (`0` when no row).
    fn indexed(&self, member: &str) -> u64 {
        self.catalog
            .read(|conn| {
                let stored: i64 = conn.query_row(
                    "SELECT COALESCE((SELECT indexed_used FROM capacity WHERE member_id = ?1), 0)",
                    params![member],
                    |row| row.get(0),
                )?;
                Ok(stored)
            })
            .unwrap()
            .try_into()
            .unwrap()
    }

    fn member_bytes(&self, member: &str) -> u64 {
        self.catalog
            .read(|conn| member_piece_bytes(conn, member))
            .unwrap()
    }

    /// The ledger's stored number and the row-derived number agree.
    fn assert_ledger_agrees(&self, member: &str) {
        assert_eq!(
            self.indexed(member),
            self.member_bytes(member),
            "indexed_used drifted from the piece rows on {member}"
        );
    }

    fn pieces(&self, chunk: &ChunkId) -> Vec<s3drive_catalog::pool::PieceRow> {
        self.catalog
            .read(|conn| pieces_of_chunk(conn, chunk))
            .unwrap()
    }
}

fn new_chunk(n: u64, size: u64, encoding: ChunkEncoding, copies: u8) -> NewChunk {
    let digests = vec![0xAB_u8; (size.div_ceil(BLOCK) * 32) as usize];
    NewChunk::new(
        chunk_id(n),
        size,
        checksum(),
        encoding,
        copies,
        digests,
        1_000,
    )
}

fn member_prefix(member: &str) -> String {
    format!("data/{member}/")
}

fn member_endpoint(member: &str) -> String {
    format!("https://{member}.example")
}

fn member_fingerprint(member: &str) -> String {
    s3drive_pool::member_endpoint_fingerprint(
        member,
        &member_endpoint(member),
        "pool",
        &member_prefix(member),
    )
}

/// The canonical physical key for a chunk id and shard (raw = `None`).
fn canonical_key(n: u64, shard: Option<u8>) -> String {
    let hex = chunk_id(n);
    let id = s3drive_pool::ChunkId::parse(hex.as_str()).unwrap();
    s3drive_pool::chunk_object_key(&id, shard)
        .unwrap()
        .as_str()
        .to_owned()
}

fn piece_digest(n: u64, shard: Option<u8>, member: &str) -> String {
    s3drive_pool::piece_key_digest(
        &member_prefix(member),
        "test-pool",
        chunk_id(n).as_str(),
        shard,
    )
}

fn piece(n: u64, index: u8, role: PieceRole, member: &str, _hint: &str) -> NewPiece {
    let shard = (role == PieceRole::Shard).then_some(index);
    let valid_shard = shard.filter(|shard| *shard <= 5);
    NewPiece {
        chunk_id: chunk_id(n),
        piece_index: index,
        role,
        member_id: member.to_owned(),
        physical_key: canonical_key(n, valid_shard),
        key_digest: piece_digest(n, valid_shard, member),
        endpoint_fingerprint: member_fingerprint(member),
        checksum: checksum(),
        member_etag: Some("\"e1\"".to_owned()),
        member_size: None,
        state: PieceState::Unverified,
        verified_at_ms: None,
        written_at_ms: 2_000,
    }
}

fn present(mut piece: NewPiece, now: u64) -> NewPiece {
    piece.state = PieceState::Present;
    piece.verified_at_ms = Some(now);
    piece
}

fn mark(n: u64, index: u8, member: &str, state: PieceState, now: u64) -> PieceStateMark {
    PieceStateMark {
        chunk_id: chunk_id(n),
        piece_index: index,
        member_id: member.to_owned(),
        state,
        member_etag: None,
        member_size: None,
        now_ms: now,
    }
}

#[test]
fn chunk_insert_and_get_round_trip_with_shape_refusals() {
    let mut f = Fixture::new("pool-pieces-chunk");
    f.add_chunk(1, 1024, ChunkEncoding::Raw, 1);
    let row = f
        .catalog
        .read(|conn| chunk_get(conn, &chunk_id(1)))
        .unwrap()
        .expect("the inserted chunk");
    assert_eq!(row.id, chunk_id(1));
    assert_eq!(row.size, 1024);
    assert_eq!(row.checksum, checksum());
    assert_eq!(row.encoding, ChunkEncoding::Raw);
    assert_eq!(row.copies, 1);
    assert_eq!(row.block_size, 1_048_576);
    assert_eq!(row.block_digests.len(), 32);
    assert!(!row.ready);
    assert_eq!(row.created_at_ms, 1_000);

    // a duplicate id is never an overwrite
    assert!(matches!(
        f.chunk(new_chunk(1, 1024, ChunkEncoding::Raw, 1)).unwrap_err(),
        ChunksError::ChunkExists(id) if id == chunk_id(1)
    ));
    assert!(
        f.catalog
            .read(|conn| chunk_get(conn, &chunk_id(77)))
            .unwrap()
            .is_none()
    );

    // the schema's size window, copies and digest count are checked before sqlite
    assert!(matches!(
        f.chunk(new_chunk(2, 0, ChunkEncoding::Raw, 1)).unwrap_err(),
        ChunksError::InvalidChunk { .. }
    ));
    assert!(matches!(
        f.chunk(new_chunk(2, 64 * BLOCK + 1, ChunkEncoding::Raw, 1))
            .unwrap_err(),
        ChunksError::InvalidChunk { .. }
    ));
    assert!(matches!(
        f.chunk(new_chunk(2, 1024, ChunkEncoding::Raw, 3))
            .unwrap_err(),
        ChunksError::InvalidChunk { .. }
    ));
    assert!(matches!(
        f.chunk(new_chunk(2, 1024, ChunkEncoding::Ec42, 2))
            .unwrap_err(),
        ChunksError::InvalidChunk { .. }
    ));
    let mut short_digests = new_chunk(2, 1024, ChunkEncoding::Raw, 1);
    short_digests.block_digests.pop();
    assert!(matches!(
        f.chunk(short_digests).unwrap_err(),
        ChunksError::InvalidChunk { .. }
    ));

    // mirror copies and EC chunks the schema allows go in
    f.add_chunk(3, 1024, ChunkEncoding::Raw, 2);
    f.add_chunk(4, 1001, ChunkEncoding::Ec42, 1);
    assert_eq!(
        f.catalog
            .read(|conn| chunk_get(conn, &chunk_id(3)))
            .unwrap()
            .unwrap()
            .copies,
        2
    );
}

#[test]
fn mark_ready_requires_the_full_present_piece_set_and_is_idempotent() {
    let mut f = Fixture::new("pool-pieces-ready");
    f.add_chunk(1, 1024, ChunkEncoding::Raw, 1);
    let ready = |f: &mut Fixture, id: u64| {
        f.catalog
            .write_immediate(|tx| chunk_mark_ready(tx, &chunk_id(id), 5_000))
    };
    // no pieces yet
    match ready(&mut f, 1).unwrap_err() {
        ChunksError::NotReady { reason, .. } => assert!(reason.contains("no pieces"), "{reason}"),
        other => panic!("expected NotReady, got {other}"),
    }
    f.add_piece(piece(
        1,
        0,
        PieceRole::Primary,
        "aws",
        "s3drive/chunks/r/aa/x",
    ));
    match ready(&mut f, 1).unwrap_err() {
        ChunksError::NotReady { reason, .. } => assert!(reason.contains("unverified"), "{reason}"),
        other => panic!("expected NotReady, got {other}"),
    }
    f.catalog
        .write_immediate(|tx| piece_mark_state(tx, mark(1, 0, "aws", PieceState::Present, 3_000)))
        .unwrap();
    ready(&mut f, 1).unwrap();
    let row = f
        .catalog
        .read(|conn| chunk_get(conn, &chunk_id(1)))
        .unwrap()
        .unwrap();
    assert!(row.ready);
    // repeating the call is a no-op
    ready(&mut f, 1).unwrap();
    assert!(matches!(
        ready(&mut f, 99).unwrap_err(),
        ChunksError::ChunkNotFound(_)
    ));

    // mirror-2: both pieces, one primary and one replica, must be present
    f.add_chunk(2, 1024, ChunkEncoding::Raw, 2);
    f.add_piece(present(
        piece(2, 0, PieceRole::Primary, "aws", "s3drive/chunks/r/aa/m"),
        3_000,
    ));
    match ready(&mut f, 2).unwrap_err() {
        ChunksError::NotReady { reason, .. } => assert!(reason.contains("expected"), "{reason}"),
        other => panic!("expected NotReady, got {other}"),
    }
    f.add_piece(piece(
        2,
        0,
        PieceRole::Replica,
        "gcs",
        "s3drive/chunks/r/aa/m",
    ));
    match ready(&mut f, 2).unwrap_err() {
        ChunksError::NotReady { reason, .. } => assert!(reason.contains("gcs"), "{reason}"),
        other => panic!("expected NotReady, got {other}"),
    }
    f.catalog
        .write_immediate(|tx| piece_mark_state(tx, mark(2, 0, "gcs", PieceState::Present, 3_000)))
        .unwrap();
    ready(&mut f, 2).unwrap();

    // ec-4-2: all six shards
    f.add_chunk(3, 1001, ChunkEncoding::Ec42, 1);
    for (index, member) in MEMBERS[..5].iter().enumerate() {
        f.add_piece(present(
            piece(
                3,
                index as u8,
                PieceRole::Shard,
                member,
                &format!("s3drive/chunks/e/aa/x/{index}"),
            ),
            3_000,
        ));
    }
    match ready(&mut f, 3).unwrap_err() {
        ChunksError::NotReady { reason, .. } => {
            assert!(reason.contains("6 shards expected"), "{reason}")
        }
        other => panic!("expected NotReady, got {other}"),
    }
    f.add_piece(piece(
        3,
        5,
        PieceRole::Shard,
        MEMBERS[5],
        "s3drive/chunks/e/aa/x/5",
    ));
    match ready(&mut f, 3).unwrap_err() {
        ChunksError::NotReady { reason, .. } => assert!(reason.contains("oss"), "{reason}"),
        other => panic!("expected NotReady, got {other}"),
    }
    f.catalog
        .write_immediate(|tx| {
            piece_mark_state(tx, mark(3, 5, MEMBERS[5], PieceState::Present, 3_000))
        })
        .unwrap();
    ready(&mut f, 3).unwrap();
    assert!(
        f.catalog
            .read(|conn| chunk_get(conn, &chunk_id(3)))
            .unwrap()
            .unwrap()
            .ready
    );
}

#[test]
fn raw_piece_upsert_moves_ledger_by_the_chunk_size() {
    let mut f = Fixture::new("pool-pieces-raw");
    f.add_chunk(1, 1024, ChunkEncoding::Raw, 1);
    let first = piece(1, 0, PieceRole::Primary, "aws", "s3drive/chunks/r/aa/x");
    f.add_piece(first.clone());
    assert_eq!(f.indexed("aws"), 1024);
    assert_eq!(f.member_bytes("aws"), 1024);
    for member in &MEMBERS[1..] {
        assert_eq!(f.indexed(member), 0);
    }
    let rows = f.pieces(&chunk_id(1));
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].state, PieceState::Unverified);
    assert_eq!(rows[0].member_id, "aws");
    assert_eq!(rows[0].piece_index, 0);
    assert_eq!(rows[0].role, PieceRole::Primary);

    // the same primary key is an update, not a second copy
    let mut updated = present(first.clone(), 3_000);
    updated.member_etag = Some("\"e2\"".to_owned());
    updated.member_size = Some(1024);
    f.upsert(updated).unwrap();
    assert_eq!(f.indexed("aws"), 1024, "an update must not double-count");
    let rows = f.pieces(&chunk_id(1));
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].state, PieceState::Present);
    assert_eq!(rows[0].member_etag.as_deref(), Some("\"e2\""));
    assert_eq!(rows[0].member_size, Some(1024));
    assert_eq!(rows[0].verified_at_ms, Some(3_000));
    assert_eq!(rows[0].written_at_ms, 2_000);

    // a second primary or a replica on a single-copy chunk is refused, no bytes move
    assert!(matches!(
        f.upsert(piece(1, 0, PieceRole::Primary, "gcs", "s3drive/chunks/r/aa/y"))
            .unwrap_err(),
        ChunksError::PieceExists { holder, .. } if holder == "aws"
    ));
    assert!(matches!(
        f.upsert(piece(
            1,
            0,
            PieceRole::Replica,
            "gcs",
            "s3drive/chunks/r/aa/y"
        ))
        .unwrap_err(),
        ChunksError::InvalidPiece { .. }
    ));
    assert_eq!(f.indexed("aws"), 1024);
    assert_eq!(f.indexed("gcs"), 0);

    // mirror-2: primary and replica on two members, each charged once
    f.add_chunk(2, 1024, ChunkEncoding::Raw, 2);
    f.add_piece(present(
        piece(2, 0, PieceRole::Primary, "aws", "s3drive/chunks/r/aa/m"),
        3_000,
    ));
    f.add_piece(present(
        piece(2, 0, PieceRole::Replica, "gcs", "s3drive/chunks/r/aa/m"),
        3_000,
    ));
    assert_eq!(f.indexed("aws"), 2048);
    assert_eq!(f.indexed("gcs"), 1024);
    f.assert_ledger_agrees("aws");
    f.assert_ledger_agrees("gcs");
    // re-upserting the replica keeps the total
    f.upsert(present(
        piece(2, 0, PieceRole::Replica, "gcs", "s3drive/chunks/r/aa/m"),
        3_500,
    ))
    .unwrap();
    assert_eq!(f.indexed("gcs"), 1024);
    // a second primary or a second replica is a taken slot
    assert!(matches!(
        f.upsert(piece(2, 0, PieceRole::Replica, "b2", "s3drive/chunks/r/aa/m"))
            .unwrap_err(),
        ChunksError::PieceExists { holder, .. } if holder == "gcs"
    ));
    assert!(matches!(
        f.upsert(piece(2, 0, PieceRole::Primary, "b2", "s3drive/chunks/r/aa/m"))
            .unwrap_err(),
        ChunksError::PieceExists { holder, .. } if holder == "aws"
    ));
    assert_eq!(f.indexed("b2"), 0);

    // unknown chunk, unknown member, unusable key and an unstamped present piece
    assert!(matches!(
        f.upsert(piece(
            99,
            0,
            PieceRole::Primary,
            "aws",
            "s3drive/chunks/r/aa/z"
        ))
        .unwrap_err(),
        ChunksError::ChunkNotFound(_)
    ));
    assert!(matches!(
        f.upsert(piece(1, 0, PieceRole::Primary, "nope", "s3drive/chunks/r/aa/z"))
            .unwrap_err(),
        ChunksError::UnknownMember(member) if member == "nope"
    ));
    let mut bad_key = piece(1, 0, PieceRole::Primary, "aws", "");
    bad_key.physical_key = "bad\nkey".to_owned();
    assert!(matches!(
        f.upsert(bad_key).unwrap_err(),
        ChunksError::InvalidProvenance {
            field: "physical key",
            ..
        }
    ));
    let unstamped = NewPiece {
        state: PieceState::Present,
        verified_at_ms: None,
        ..piece(1, 0, PieceRole::Primary, "aws", "s3drive/chunks/r/aa/x")
    };
    assert!(matches!(
        f.upsert(unstamped).unwrap_err(),
        ChunksError::InvalidPiece { .. }
    ));
}

#[test]
fn ec_shards_charge_the_shard_size_each() {
    let mut f = Fixture::new("pool-pieces-ec");
    // ceil(1001 / 4) = 251, rounded up to even = 252
    f.add_chunk(1, 1001, ChunkEncoding::Ec42, 1);
    for (index, member) in MEMBERS.iter().enumerate() {
        f.add_piece(present(
            piece(
                1,
                index as u8,
                PieceRole::Shard,
                member,
                &format!("s3drive/chunks/e/aa/x/{index}"),
            ),
            3_000,
        ));
        assert_eq!(f.indexed(member), 252, "shard {index} size");
        assert_eq!(f.member_bytes(member), 252);
    }
    let rows = f.pieces(&chunk_id(1));
    assert_eq!(rows.len(), 6);
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(row.piece_index, index as u8);
        assert_eq!(row.role, PieceRole::Shard);
        assert_eq!(row.state, PieceState::Present);
    }
    let total: u64 = MEMBERS.iter().map(|member| f.member_bytes(member)).sum();
    assert_eq!(total, 6 * 252);

    // a second shard at the same index on another member is a taken slot
    assert!(matches!(
        f.upsert(piece(
            1,
            2,
            PieceRole::Shard,
            "aws",
            "s3drive/chunks/e/aa/x/2"
        ))
        .unwrap_err(),
        ChunksError::PieceExists { holder, .. } if holder == "b2"
    ));
    assert_eq!(f.indexed("aws"), 252);
    // a raw role on an EC chunk is refused
    assert!(matches!(
        f.upsert(piece(
            1,
            0,
            PieceRole::Primary,
            "aws",
            "s3drive/chunks/e/aa/x/0"
        ))
        .unwrap_err(),
        ChunksError::InvalidPiece { .. }
    ));
    // an index above 5 is refused before anything else
    assert!(matches!(
        f.upsert(piece(
            1,
            6,
            PieceRole::Shard,
            "aws",
            "s3drive/chunks/e/aa/x/6"
        ))
        .unwrap_err(),
        ChunksError::InvalidPiece { .. }
    ));

    // a raw chunk refuses a shard and a non-zero index
    f.add_chunk(2, 1024, ChunkEncoding::Raw, 2);
    assert!(matches!(
        f.upsert(piece(
            2,
            0,
            PieceRole::Shard,
            "aws",
            "s3drive/chunks/r/aa/x/0"
        ))
        .unwrap_err(),
        ChunksError::InvalidPiece { .. }
    ));
    assert!(matches!(
        f.upsert(piece(
            2,
            1,
            PieceRole::Replica,
            "aws",
            "s3drive/chunks/r/aa/x"
        ))
        .unwrap_err(),
        ChunksError::InvalidPiece { .. }
    ));
}

#[test]
fn marked_state_updates_etag_size_and_stamp_without_moving_the_ledger() {
    let mut f = Fixture::new("pool-pieces-mark");
    f.add_chunk(1, 1024, ChunkEncoding::Raw, 1);
    let mut initial = piece(1, 0, PieceRole::Primary, "aws", "s3drive/chunks/r/aa/x");
    initial.member_etag = None;
    f.add_piece(initial);
    assert_eq!(f.indexed("aws"), 1024);

    f.catalog
        .write_immediate(|tx| {
            piece_mark_state(
                tx,
                PieceStateMark {
                    chunk_id: chunk_id(1),
                    piece_index: 0,
                    member_id: "aws".to_owned(),
                    state: PieceState::Present,
                    member_etag: Some("\"e9\"".to_owned()),
                    member_size: Some(1024),
                    now_ms: 4_000,
                },
            )
        })
        .unwrap();
    let row = f.pieces(&chunk_id(1)).remove(0);
    assert_eq!(row.state, PieceState::Present);
    assert_eq!(row.member_etag.as_deref(), Some("\"e9\""));
    assert_eq!(row.member_size, Some(1024));
    assert_eq!(row.verified_at_ms, Some(4_000));
    assert_eq!(row.written_at_ms, 2_000);
    assert_eq!(f.indexed("aws"), 1024);

    // a mark without etag/size keeps what was stored and moves the stamp
    f.catalog
        .write_immediate(|tx| piece_mark_state(tx, mark(1, 0, "aws", PieceState::Stale, 5_000)))
        .unwrap();
    let row = f.pieces(&chunk_id(1)).remove(0);
    assert_eq!(row.state, PieceState::Stale);
    assert_eq!(row.member_etag.as_deref(), Some("\"e9\""));
    assert_eq!(row.member_size, Some(1024));
    assert_eq!(row.verified_at_ms, Some(5_000));

    f.catalog
        .write_immediate(|tx| {
            let mut missing = mark(1, 0, "aws", PieceState::Missing, 6_000);
            missing.member_etag = Some("\"gone\"".to_owned());
            piece_mark_state(tx, missing)
        })
        .unwrap();
    let row = f.pieces(&chunk_id(1)).remove(0);
    assert_eq!(row.state, PieceState::Missing);
    assert_eq!(row.member_etag.as_deref(), Some("\"gone\""));
    assert_eq!(row.verified_at_ms, Some(6_000));

    // a re-check can find it present again
    f.catalog
        .write_immediate(|tx| piece_mark_state(tx, mark(1, 0, "aws", PieceState::Present, 7_000)))
        .unwrap();
    assert_eq!(f.pieces(&chunk_id(1))[0].state, PieceState::Present);
    assert_eq!(f.pieces(&chunk_id(1))[0].verified_at_ms, Some(7_000));
    assert_eq!(f.indexed("aws"), 1024);
    f.assert_ledger_agrees("aws");

    // unverified is not a check result
    assert!(matches!(
        f.catalog
            .write_immediate(|tx| piece_mark_state(
                tx,
                mark(1, 0, "aws", PieceState::Unverified, 8_000)
            ))
            .unwrap_err(),
        ChunksError::InvalidPiece { .. }
    ));
    // unknown piece, unknown chunk, bad index, bad etag
    assert!(matches!(
        f.catalog
            .write_immediate(|tx| piece_mark_state(
                tx,
                mark(1, 0, "gcs", PieceState::Present, 8_000)
            ))
            .unwrap_err(),
        ChunksError::PieceNotFound { .. }
    ));
    assert!(matches!(
        f.catalog
            .write_immediate(|tx| piece_mark_state(
                tx,
                mark(99, 0, "aws", PieceState::Present, 8_000)
            ))
            .unwrap_err(),
        ChunksError::ChunkNotFound(_)
    ));
    assert!(matches!(
        f.catalog
            .write_immediate(|tx| piece_mark_state(
                tx,
                mark(1, 6, "aws", PieceState::Present, 8_000)
            ))
            .unwrap_err(),
        ChunksError::InvalidPiece { .. }
    ));
    assert!(matches!(
        f.catalog
            .write_immediate(|tx| {
                let mut bad = mark(1, 0, "aws", PieceState::Present, 8_000);
                bad.member_etag = Some("bad\netag".to_owned());
                piece_mark_state(tx, bad)
            })
            .unwrap_err(),
        ChunksError::Catalog(FederationError::InvalidKey { .. })
    ));
}

#[test]
fn confirmed_delete_drops_the_row_and_its_bytes_and_is_idempotent() {
    let mut f = Fixture::new("pool-pieces-delete");
    f.add_chunk(1, 1024, ChunkEncoding::Raw, 2);
    f.add_piece(present(
        piece(1, 0, PieceRole::Primary, "aws", "s3drive/chunks/r/aa/m"),
        3_000,
    ));
    f.add_piece(present(
        piece(1, 0, PieceRole::Replica, "gcs", "s3drive/chunks/r/aa/m"),
        3_000,
    ));
    assert_eq!(f.indexed("aws"), 1024);
    assert_eq!(f.indexed("gcs"), 1024);

    f.catalog
        .write_immediate(|tx| piece_delete_confirmed(tx, &chunk_id(1), 0, "aws"))
        .unwrap();
    assert_eq!(f.indexed("aws"), 0);
    assert_eq!(f.indexed("gcs"), 1024);
    f.assert_ledger_agrees("aws");
    f.assert_ledger_agrees("gcs");
    let rows = f.pieces(&chunk_id(1));
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].member_id, "gcs");
    assert_eq!(rows[0].role, PieceRole::Replica);

    // the same confirmation a second time is a no-op
    f.catalog
        .write_immediate(|tx| piece_delete_confirmed(tx, &chunk_id(1), 0, "aws"))
        .unwrap();
    assert_eq!(f.indexed("aws"), 0);
    assert_eq!(f.indexed("gcs"), 1024);
    // a piece that was never there and an unknown chunk change nothing either
    f.catalog
        .write_immediate(|tx| piece_delete_confirmed(tx, &chunk_id(1), 3, "b2"))
        .unwrap();
    f.catalog
        .write_immediate(|tx| piece_delete_confirmed(tx, &chunk_id(77), 0, "aws"))
        .unwrap();
    assert_eq!(f.indexed("b2"), 0);
    assert_eq!(f.pieces(&chunk_id(1)).len(), 1);

    // the last piece goes and the member's number returns to zero
    f.catalog
        .write_immediate(|tx| piece_delete_confirmed(tx, &chunk_id(1), 0, "gcs"))
        .unwrap();
    assert_eq!(f.indexed("gcs"), 0);
    assert!(f.pieces(&chunk_id(1)).is_empty());
    f.assert_ledger_agrees("aws");
    f.assert_ledger_agrees("gcs");

    // a bad member id is refused by name
    assert!(matches!(
        f.catalog
            .write_immediate(|tx| piece_delete_confirmed(tx, &chunk_id(1), 0, "BAD"))
            .unwrap_err(),
        ChunksError::Catalog(FederationError::InvalidMemberId { .. })
    ));
}

#[test]
fn swap_moves_piece_and_ledger_between_members() {
    let mut f = Fixture::new("pool-pieces-swap");
    f.add_chunk(1, 2048, ChunkEncoding::Raw, 2);
    f.add_piece(present(
        piece(1, 0, PieceRole::Primary, "aws", "s3drive/chunks/r/aa/x"),
        3_000,
    ));
    f.add_piece(present(
        piece(1, 0, PieceRole::Replica, "gcs", "s3drive/chunks/r/aa/x"),
        3_000,
    ));
    assert_eq!(f.indexed("aws"), 2048);
    assert_eq!(f.indexed("gcs"), 2048);
    assert_eq!(f.indexed("b2"), 0);

    let swap = PieceSwap {
        chunk_id: chunk_id(1),
        piece_index: 0,
        from_member: "aws".to_owned(),
        to_member: "b2".to_owned(),
        physical_key: canonical_key(1, None),
        key_digest: piece_digest(1, None, "b2"),
        endpoint_fingerprint: member_fingerprint("b2"),
        checksum: checksum(),
        member_etag: Some("\"b2e\"".to_owned()),
        member_size: Some(2048),
        now_ms: 9_000,
    };
    f.catalog
        .write_immediate(|tx| piece_swap_member(tx, swap.clone()))
        .unwrap();
    assert_eq!(f.indexed("aws"), 0);
    assert_eq!(f.indexed("b2"), 2048);
    assert_eq!(f.indexed("gcs"), 2048);
    f.assert_ledger_agrees("aws");
    f.assert_ledger_agrees("b2");
    f.assert_ledger_agrees("gcs");
    let rows = f.pieces(&chunk_id(1));
    assert_eq!(rows.len(), 2);
    let moved = rows.iter().find(|row| row.member_id == "b2").unwrap();
    assert_eq!(moved.role, PieceRole::Primary);
    assert_eq!(moved.state, PieceState::Present);
    assert_eq!(moved.verified_at_ms, Some(9_000));
    assert_eq!(moved.written_at_ms, 9_000);
    assert_eq!(moved.member_etag.as_deref(), Some("\"b2e\""));
    assert_eq!(moved.endpoint_fingerprint, member_fingerprint("b2"));

    // the source is gone now
    assert!(matches!(
        f.catalog
            .write_immediate(|tx| piece_swap_member(tx, swap.clone()))
            .unwrap_err(),
        ChunksError::PieceNotFound { .. }
    ));
    // the destination slot is occupied by b2's row
    let onto_taken = PieceSwap {
        from_member: "gcs".to_owned(),
        to_member: "b2".to_owned(),
        ..swap.clone()
    };
    assert!(matches!(
        f.catalog
            .write_immediate(|tx| piece_swap_member(tx, onto_taken))
            .unwrap_err(),
        ChunksError::PieceExists { holder, .. } if holder == "b2"
    ));
    // same member on both sides and unknown members are refused
    let same = PieceSwap {
        from_member: "gcs".to_owned(),
        to_member: "gcs".to_owned(),
        ..swap.clone()
    };
    assert!(matches!(
        f.catalog
            .write_immediate(|tx| piece_swap_member(tx, same))
            .unwrap_err(),
        ChunksError::InvalidPiece { .. }
    ));
    let unknown = PieceSwap {
        to_member: "nope".to_owned(),
        ..swap.clone()
    };
    assert!(matches!(
        f.catalog
            .write_immediate(|tx| piece_swap_member(tx, unknown))
            .unwrap_err(),
        ChunksError::UnknownMember(member) if member == "nope"
    ));
    let missing_chunk = PieceSwap {
        chunk_id: chunk_id(99),
        ..swap
    };
    assert!(matches!(
        f.catalog
            .write_immediate(|tx| piece_swap_member(tx, missing_chunk))
            .unwrap_err(),
        ChunksError::ChunkNotFound(_)
    ));
    assert_eq!(f.indexed("aws"), 0);
    assert_eq!(f.indexed("b2"), 2048);
    assert_eq!(f.indexed("gcs"), 2048);

    // an EC shard lands on a member that already holds another shard of the same
    // chunk: the member's number is the sum of its rows
    f.add_chunk(2, 1001, ChunkEncoding::Ec42, 1);
    for (index, member) in MEMBERS.iter().enumerate() {
        f.add_piece(present(
            piece(
                2,
                index as u8,
                PieceRole::Shard,
                member,
                &format!("s3drive/chunks/e/aa/x/{index}"),
            ),
            3_000,
        ));
    }
    let shard_swap = PieceSwap {
        chunk_id: chunk_id(2),
        piece_index: 0,
        from_member: "aws".to_owned(),
        to_member: "gcs".to_owned(),
        physical_key: canonical_key(2, Some(0)),
        key_digest: piece_digest(2, Some(0), "gcs"),
        endpoint_fingerprint: member_fingerprint("gcs"),
        checksum: checksum(),
        member_etag: Some("\"e3\"".to_owned()),
        member_size: Some(252),
        now_ms: 9_500,
    };
    f.catalog
        .write_immediate(|tx| piece_swap_member(tx, shard_swap))
        .unwrap();
    assert_eq!(f.indexed("aws"), 0);
    // gcs already holds the raw chunk-1 replica (2048) and now two shards of
    // chunk 2 (2 x 252): the member's number is the sum of its rows
    assert_eq!(f.indexed("gcs"), 2048 + 504);
    assert_eq!(f.member_bytes("gcs"), 2048 + 504);
    // b2 holds the moved raw primary (2048) and its own shard 2 (252)
    assert_eq!(f.indexed("b2"), 2048 + 252);
    f.assert_ledger_agrees("b2");
    let rows = f.pieces(&chunk_id(2));
    assert_eq!(rows.len(), 6);
    let moved = rows
        .iter()
        .find(|row| row.member_id == "gcs" && row.piece_index == 0)
        .unwrap();
    assert_eq!(moved.role, PieceRole::Shard);
    assert_eq!(moved.state, PieceState::Present);
}

#[test]
fn rollback_leaves_no_rows_and_no_ledger_delta() {
    let mut f = Fixture::new("pool-pieces-rollback");
    // insert + upsert inside one unit that then fails: nothing sticks
    let refused = f.catalog.write_immediate(|tx| {
        chunk_insert(tx, new_chunk(1, 1024, ChunkEncoding::Raw, 1))?;
        piece_upsert(
            tx,
            present(
                piece(1, 0, PieceRole::Primary, "aws", "s3drive/chunks/r/aa/x"),
                3_000,
            ),
        )?;
        Err::<(), _>(ChunksError::ChunkNotFound(chunk_id(1)))
    });
    assert!(refused.is_err());
    assert!(
        f.catalog
            .read(|conn| chunk_get(conn, &chunk_id(1)))
            .unwrap()
            .is_none()
    );
    assert!(f.pieces(&chunk_id(1)).is_empty());
    assert_eq!(f.indexed("aws"), 0);
    assert_eq!(f.member_bytes("aws"), 0);

    // a failed unit after a delete and a swap leaves the committed rows alone
    f.add_chunk(2, 1024, ChunkEncoding::Raw, 2);
    f.add_piece(present(
        piece(2, 0, PieceRole::Primary, "aws", "s3drive/chunks/r/aa/m"),
        3_000,
    ));
    f.add_piece(present(
        piece(2, 0, PieceRole::Replica, "gcs", "s3drive/chunks/r/aa/m"),
        3_000,
    ));
    let refused = f.catalog.write_immediate(|tx| {
        piece_delete_confirmed(tx, &chunk_id(2), 0, "aws")?;
        piece_swap_member(
            tx,
            PieceSwap {
                chunk_id: chunk_id(2),
                piece_index: 0,
                from_member: "gcs".to_owned(),
                to_member: "b2".to_owned(),
                physical_key: canonical_key(2, None),
                key_digest: piece_digest(2, None, "b2"),
                endpoint_fingerprint: member_fingerprint("b2"),
                checksum: checksum(),
                member_etag: None,
                member_size: None,
                now_ms: 9_000,
            },
        )?;
        Err::<(), _>(ChunksError::ChunkNotFound(chunk_id(2)))
    });
    assert!(refused.is_err());
    let rows = f.pieces(&chunk_id(2));
    assert_eq!(rows.len(), 2);
    assert_eq!(f.indexed("aws"), 1024);
    assert_eq!(f.indexed("gcs"), 1024);
    assert_eq!(f.indexed("b2"), 0);
    f.assert_ledger_agrees("aws");
    f.assert_ledger_agrees("gcs");
    f.assert_ledger_agrees("b2");
}

#[test]
fn ledger_equals_the_piece_rows_through_a_mixed_scenario() {
    let mut f = Fixture::new("pool-pieces-mixed");
    f.add_chunk(1, 1000, ChunkEncoding::Raw, 1);
    f.add_chunk(2, 700, ChunkEncoding::Raw, 2);
    f.add_chunk(3, 1001, ChunkEncoding::Ec42, 1);

    f.add_piece(present(
        piece(1, 0, PieceRole::Primary, "aws", "s3drive/chunks/r/aa/1"),
        3_000,
    ));
    f.add_piece(present(
        piece(2, 0, PieceRole::Primary, "aws", "s3drive/chunks/r/aa/2"),
        3_000,
    ));
    f.add_piece(present(
        piece(2, 0, PieceRole::Replica, "gcs", "s3drive/chunks/r/aa/2"),
        3_000,
    ));
    f.add_piece(present(
        piece(3, 0, PieceRole::Shard, "aws", "s3drive/chunks/e/aa/3/0"),
        3_000,
    ));
    f.add_piece(present(
        piece(3, 1, PieceRole::Shard, "gcs", "s3drive/chunks/e/aa/3/1"),
        3_000,
    ));

    // aws: 1000 + 700 + 252 = 1952; gcs: 700 + 252 = 952
    assert_eq!(f.indexed("aws"), 1952);
    assert_eq!(f.indexed("gcs"), 952);
    for member in MEMBERS {
        f.assert_ledger_agrees(member);
    }

    // delete the mirror primary on aws: -700
    f.catalog
        .write_immediate(|tx| piece_delete_confirmed(tx, &chunk_id(2), 0, "aws"))
        .unwrap();
    assert_eq!(f.indexed("aws"), 1252);
    f.assert_ledger_agrees("aws");

    // swap the EC shard from gcs to b2: -252 / +252
    f.catalog
        .write_immediate(|tx| {
            piece_swap_member(
                tx,
                PieceSwap {
                    chunk_id: chunk_id(3),
                    piece_index: 1,
                    from_member: "gcs".to_owned(),
                    to_member: "b2".to_owned(),
                    physical_key: canonical_key(3, Some(1)),
                    key_digest: piece_digest(3, Some(1), "b2"),
                    endpoint_fingerprint: member_fingerprint("b2"),
                    checksum: checksum(),
                    member_etag: None,
                    member_size: Some(252),
                    now_ms: 9_000,
                },
            )
        })
        .unwrap();
    assert_eq!(f.indexed("gcs"), 700);
    assert_eq!(f.indexed("b2"), 252);
    for member in MEMBERS {
        f.assert_ledger_agrees(member);
    }

    // drain everything: every member returns to zero
    for (chunk, index, member) in [
        (1_u64, 0_u8, "aws"),
        (2, 0, "gcs"),
        (3, 0, "aws"),
        (3, 1, "b2"),
    ] {
        f.catalog
            .write_immediate(|tx| piece_delete_confirmed(tx, &chunk_id(chunk), index, member))
            .unwrap();
    }
    for member in MEMBERS {
        assert_eq!(f.indexed(member), 0);
        assert_eq!(f.member_bytes(member), 0);
    }
}

#[test]
fn two_connections_serialize_and_the_second_sees_the_committed_rows() {
    let mut f = Fixture::new("pool-pieces-concurrency");
    f.add_chunk(1, 1024, ChunkEncoding::Raw, 1);
    f.add_chunk(2, 1024, ChunkEncoding::Raw, 1);

    let path = f.path.clone();
    let (locked_tx, locked_rx) = mpsc::channel::<()>();
    let writer = std::thread::spawn(move || {
        let mut catalog = PoolCatalog::open(&path, PoolMeta::new("test-pool"), 1_000).unwrap();
        catalog
            .write_immediate(|tx| {
                // hold the IMMEDIATE write lock while the rival tries to write
                let _ = locked_tx.send(());
                std::thread::sleep(Duration::from_millis(150));
                piece_upsert(
                    tx,
                    present(
                        piece(1, 0, PieceRole::Primary, "aws", "s3drive/chunks/r/aa/1"),
                        3_000,
                    ),
                )
            })
            .unwrap();
    });
    locked_rx.recv().unwrap();
    // the second connection waits behind the first writer (busy_timeout), then
    // commits its own piece without a loss
    let mut rival = f.second();
    rival
        .write_immediate(|tx| {
            piece_upsert(
                tx,
                present(
                    piece(2, 0, PieceRole::Primary, "gcs", "s3drive/chunks/r/aa/2"),
                    3_500,
                ),
            )
        })
        .unwrap();
    writer.join().unwrap();

    assert_eq!(f.pieces(&chunk_id(1)).len(), 1);
    assert_eq!(f.pieces(&chunk_id(2)).len(), 1);
    assert_eq!(f.indexed("aws"), 1024);
    assert_eq!(f.indexed("gcs"), 1024);
    f.assert_ledger_agrees("aws");
    f.assert_ledger_agrees("gcs");

    // a rival that repeats the slot after the commit gets the typed refusal
    assert!(matches!(
        rival
            .write_immediate(|tx| piece_upsert(
                tx,
                present(
                    piece(1, 0, PieceRole::Primary, "b2", "s3drive/chunks/r/aa/1"),
                    4_000
                )
            ))
            .unwrap_err(),
        ChunksError::PieceExists { holder, .. } if holder == "aws"
    ));
    assert_eq!(f.indexed("b2"), 0);
}
