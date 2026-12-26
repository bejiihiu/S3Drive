//! Chunk catalog rows through the public surface: every chunk table's stored
//! shape comes back as its row struct, the enum spellings match the DDL, ids and
//! keys are validated (and escaped in errors), and the rows ride the existing
//! `PoolCatalog::read` / `write` / `write_immediate` doors.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use rusqlite::{Connection, params};
use s3drive_catalog::pool::model::{
    ChunkEncoding, ChunkId, ChunkRefRow, ChunkRow, ChunkTxnRow, ChunkUploadRow, DailyCounterRow,
    FileRef, FileRow, FileState, GcCandidateRow, GenerationRow, PieceIntentRow, PieceIntentState,
    PieceOp, PieceRole, PieceRow, PieceState, PlacementCounterRow, Protection, ReservationRow,
    SnapshotRefRow, SnapshotRow, SnapshotState, TxnChunkRow, TxnChunkState, TxnKind, TxnState,
    UploadChunkRow, UploadPartRow, UploadState, validate_file_key, validate_hex64, validate_key,
};
use s3drive_catalog::pool::{FederationError, PoolCatalog, PoolMeta};
use s3drive_testkit::TestDir;

const CHUNK_ID: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const OTHER_CHUNK_ID: &str = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
const FILE_REF: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const SHA_HEX: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const DIGEST_HEX: &str = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";

/// The derived file ref of a logical key (64 lowercase hex).
fn ref_of(key: &str) -> String {
    FileRef::of_key(key).to_string()
}

/// A 64-hex digest body for a provenance column the row mapper only shape-checks.
fn hex_digest(fill: char) -> String {
    fill.to_string().repeat(64)
}

struct Fixture {
    catalog: PoolCatalog,
    db: Connection,
    _dir: TestDir,
}

impl Fixture {
    fn new(tag: &str) -> Self {
        let dir = TestDir::new(tag);
        let path = dir.join("catalog.db");
        let catalog =
            PoolCatalog::open(&path, PoolMeta::new("test-pool"), 1_700_000_000_000).unwrap();
        let db = Connection::open(&path).unwrap();
        db.pragma_update(None, "foreign_keys", "ON").unwrap();
        let fixture = Self {
            catalog,
            db,
            _dir: dir,
        };
        fixture.exec(
            "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode, weight,
                 capacity_limit, failure_domain, health, lifecycle, health_at_ms, added_at_ms,
                 detached_at_ms)
             VALUES ('aws', 's3', 'https://s3.example', 'eu-west-1', 'pool', 'data', 'managed',
                 1, NULL, 'provider:aws', 'healthy', 'attached', NULL, 10, NULL)",
            [],
        );
        fixture
    }

    fn exec(&self, sql: &str, params: impl rusqlite::Params) {
        self.db.execute(sql, params).unwrap();
    }

    fn chunk(&self, id: &str) {
        self.exec(
            "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size, block_digests,
                 ready, created_at_ms)
             VALUES (?1, 1234, 'sha256:AAAA', 'raw', 1, 1048576, ?2, 1, 11)",
            params![id, vec![0xAB_u8; 32]],
        );
    }

    fn file(&self) {
        self.exec(
            "INSERT INTO chunk_files(file_key, file_ref, generation, size, chunk_size,
                 manifest_sha256, head_etag, state, created_at_ms, modified_at_ms,
                 deleted_at_ms)
             VALUES ('s3drive/data/f1', ?1, 1, 1234, 4, ?2, '\"etag\"', 'live', 10, 20, NULL)",
            params![ref_of("s3drive/data/f1"), SHA_HEX],
        );
    }

    fn generation(&self) {
        self.exec(
            "INSERT INTO chunk_generations(file_key, generation, manifest_key,
                 manifest_sha256, size, chunk_size, chunk_count, parent_generation,
                 created_at_ms)
             VALUES ('s3drive/data/f1', 1, '.s3drive/chunks/manifests/r/1.cbor', ?1, 1234, 4,
                 2, NULL, 10)",
            params![SHA_HEX],
        );
    }

    fn txn(&self) {
        self.exec(
            "INSERT INTO chunk_transactions(id, kind, file_key, file_ref, upload_id,
                 base_generation, new_generation, state, chunk_size, size, manifest_key,
                 manifest_sha256, control_etag, detail, created_at_ms, touched_at_ms)
             VALUES ('txn-1', 'put', 's3drive/data/f1', ?1, NULL, 0, 1, 'prepare', 4, 1234,
                 NULL, NULL, NULL, NULL, 10, 20)",
            params![ref_of("s3drive/data/f1")],
        );
    }

    fn upload(&self) {
        self.exec(
            "INSERT INTO chunk_uploads(upload_id, file_key, file_ref, base_generation,
                 new_generation, base_etag, chunk_size, protection, state, bytes_received,
                 chunks_finalized, spool_dir, created_at_ms, touched_at_ms)
             VALUES ('chk1:up1', 's3drive/data/f1', ?1, 0, 1, NULL, 4, 'single', 'open', 0, 0,
                 NULL, 10, 20)",
            params![ref_of("s3drive/data/f1")],
        );
    }

    fn snapshot(&self) {
        self.exec(
            "INSERT INTO chunk_snapshots(id, name, state, record_key, created_at_ms)
             VALUES ('snap-1', 'before', 'active', '.s3drive/chunks/snapshots/snap-1.json', 10)",
            [],
        );
    }

    fn read<T>(
        &self,
        sql: &str,
        params: &[&dyn rusqlite::ToSql],
        from: fn(&rusqlite::Row<'_>) -> Result<T, FederationError>,
    ) -> T {
        query_one(&self.db, sql, params, from).unwrap()
    }
}

fn query_one<T>(
    conn: &Connection,
    sql: &str,
    params: &[&dyn rusqlite::ToSql],
    from: fn(&rusqlite::Row<'_>) -> Result<T, FederationError>,
) -> Result<T, FederationError> {
    let mut statement = conn.prepare(sql)?;
    let mut rows = statement.query(params)?;
    match rows.next()? {
        Some(row) => from(row),
        None => panic!("no row for {sql}"),
    }
}

fn query_err<T: std::fmt::Debug>(
    conn: &Connection,
    sql: &str,
    params: &[&dyn rusqlite::ToSql],
    from: fn(&rusqlite::Row<'_>) -> Result<T, FederationError>,
) -> FederationError {
    let mut statement = conn.prepare(sql).unwrap();
    let mut rows = statement.query(params).unwrap();
    let row = rows.next().unwrap().expect("a row to read");
    from(row).expect_err("the row was expected to be refused")
}

#[test]
fn chunk_round_trips_and_refuses_broken_rows() {
    let f = Fixture::new("pool-model-chunk");
    f.chunk(CHUNK_ID);
    let row = f.read(
        "SELECT * FROM chunks WHERE id = ?1",
        &[&CHUNK_ID],
        ChunkRow::from_row,
    );
    assert_eq!(row.id.as_str(), CHUNK_ID);
    assert_eq!(row.size, 1234);
    assert_eq!(row.checksum.to_string(), "sha256:AAAA");
    assert_eq!(row.encoding, ChunkEncoding::Raw);
    assert_eq!(row.copies, 1);
    assert_eq!(row.block_size, 1_048_576);
    assert_eq!(row.block_digests, vec![0xAB_u8; 32]);
    assert!(row.ready);
    assert_eq!(row.created_at_ms, 11);

    // a hand-edited row gets a typed refusal, never a panic or a wrong answer
    f.db.pragma_update(None, "ignore_check_constraints", "ON")
        .unwrap();
    f.exec(
        "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size, block_digests,
             ready, created_at_ms)
         VALUES (?1, 1234, 'sha256:AAAA', 'gzip', 1, 1048576, ?2, 1, 11)",
        params![OTHER_CHUNK_ID, vec![0xAB_u8; 32]],
    );
    let error = query_err(
        &f.db,
        "SELECT * FROM chunks WHERE id = ?1",
        &[&OTHER_CHUNK_ID],
        ChunkRow::from_row,
    );
    match &error {
        FederationError::CorruptRow { table, reason, .. } => {
            assert_eq!(*table, "chunks");
            assert!(reason.contains("unknown encoding"), "{error}");
        }
        other => panic!("expected CorruptRow, got {other}"),
    }
    // an id with the wrong shape is refused by the mapper, not just the schema
    f.exec(
        "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size, block_digests,
             ready, created_at_ms)
         VALUES ('NOT-HEX', 1234, 'sha256:AAAA', 'raw', 1, 1048576, ?1, 1, 11)",
        params![vec![0xAB_u8; 32]],
    );
    let error = query_err(
        &f.db,
        "SELECT * FROM chunks WHERE id = 'NOT-HEX'",
        &[],
        ChunkRow::from_row,
    );
    assert!(
        error.to_string().contains("chunk id"),
        "the bad id is named: {error}"
    );
}

#[test]
fn piece_round_trips_with_optional_fields_and_role_states() {
    let f = Fixture::new("pool-model-piece");
    f.chunk(CHUNK_ID);
    let shard_key = format!("s3drive/chunks/e/aa/{CHUNK_ID}/2");
    let digest = format!("blake3:{}", hex_digest('c'));
    let fingerprint = format!("sha256:{}", hex_digest('d'));
    f.exec(
        "INSERT INTO chunk_pieces(chunk_id, piece_index, role, member_id, physical_key,
             key_digest, endpoint_fingerprint, checksum, member_etag, member_size, state,
             verified_at_ms, written_at_ms)
         VALUES (?1, 2, 'shard', 'aws', ?2, ?3, ?4,
             'sha256:EEEE', '\"e9\"', 512, 'present', 30, 20)",
        params![CHUNK_ID, shard_key, digest, fingerprint],
    );
    let row = f.read(
        "SELECT * FROM chunk_pieces WHERE chunk_id = ?1",
        &[&CHUNK_ID],
        PieceRow::from_row,
    );
    assert_eq!(row.chunk_id.as_str(), CHUNK_ID);
    assert_eq!(row.piece_index, 2);
    assert_eq!(row.role, PieceRole::Shard);
    assert_eq!(row.member_id, "aws");
    assert_eq!(row.physical_key, shard_key);
    assert_eq!(row.key_digest, digest);
    assert_eq!(row.endpoint_fingerprint, fingerprint);
    assert_eq!(row.checksum.to_string(), "sha256:EEEE");
    assert_eq!(row.member_etag.as_deref(), Some("\"e9\""));
    assert_eq!(row.member_size, Some(512));
    assert_eq!(row.state, PieceState::Present);
    assert_eq!(row.verified_at_ms, Some(30));
    assert_eq!(row.written_at_ms, 20);

    // nullable fields stay None and the defaults match the DDL
    f.chunk(OTHER_CHUNK_ID);
    let raw_key = format!("s3drive/chunks/r/ee/{OTHER_CHUNK_ID}");
    f.exec(
        "INSERT INTO chunk_pieces(chunk_id, role, member_id, physical_key, key_digest,
             endpoint_fingerprint, checksum, state, written_at_ms)
         VALUES (?1, 'primary', 'aws', ?2, ?3, ?4,
             'sha256:AAAA', 'unverified', 21)",
        params![OTHER_CHUNK_ID, raw_key, digest, fingerprint],
    );
    let other = f.read(
        "SELECT * FROM chunk_pieces WHERE chunk_id = ?1",
        &[&OTHER_CHUNK_ID],
        PieceRow::from_row,
    );
    assert_eq!(other.piece_index, 0);
    assert_eq!(other.role, PieceRole::Primary);
    assert_eq!(other.member_etag, None);
    assert_eq!(other.member_size, None);
    assert_eq!(other.state, PieceState::Unverified);
    assert_eq!(other.verified_at_ms, None);
}

#[test]
fn a_piece_row_with_a_control_character_key_is_escaped_in_the_error() {
    let f = Fixture::new("pool-model-piece-escape");
    f.chunk(CHUNK_ID);
    f.exec(
        "INSERT INTO chunk_pieces(chunk_id, role, member_id, physical_key, key_digest,
             endpoint_fingerprint, checksum, state, written_at_ms)
         VALUES (?1, 'primary', 'aws', 'bad_key', 'blake3:cc', 'sha256:dd',
             'sha256:AAAA', 'present', 21)",
        params![CHUNK_ID],
    );
    f.exec(
        "UPDATE chunk_pieces SET physical_key = 'evil' || char(10) || 'fake log line'",
        [],
    );
    let error = query_err(
        &f.db,
        "SELECT * FROM chunk_pieces WHERE chunk_id = ?1",
        &[&CHUNK_ID],
        PieceRow::from_row,
    );
    let text = error.to_string();
    assert!(
        matches!(error, FederationError::CorruptRow { .. }),
        "{text}"
    );
    assert!(
        !text.contains('\n'),
        "the error must not carry a newline: {text}"
    );
    assert!(
        text.contains("\\n"),
        "the control character is escaped: {text}"
    );
}

#[test]
fn file_and_generation_and_ref_round_trip() {
    let f = Fixture::new("pool-model-file");
    f.chunk(CHUNK_ID);
    f.file();
    let file = f.read(
        "SELECT * FROM chunk_files WHERE file_key = 's3drive/data/f1'",
        &[],
        FileRow::from_row,
    );
    assert_eq!(file.file_key, "s3drive/data/f1");
    assert_eq!(file.file_ref.as_str(), ref_of("s3drive/data/f1"));
    assert_eq!(file.generation, 1);
    assert_eq!(file.size, 1234);
    assert_eq!(file.chunk_size, 4);
    assert_eq!(file.manifest_sha256.as_deref(), Some(SHA_HEX));
    assert_eq!(file.head_etag.as_deref(), Some("\"etag\""));
    assert_eq!(file.state, FileState::Live);
    assert!(!file.is_deleted());
    assert_eq!(file.created_at_ms, 10);
    assert_eq!(file.modified_at_ms, 20);
    assert_eq!(file.deleted_at_ms, None);

    // a tombstone keeps its nullable bits
    f.exec(
        "INSERT INTO chunk_files(file_key, file_ref, generation, size, chunk_size, state,
             created_at_ms, modified_at_ms, deleted_at_ms)
         VALUES ('s3drive/data/gone', ?1, 0, 0, 4, 'live', 10, 10, NULL)",
        params![ref_of("s3drive/data/gone")],
    );
    let zero = f.read(
        "SELECT * FROM chunk_files WHERE file_key = 's3drive/data/gone'",
        &[],
        FileRow::from_row,
    );
    assert_eq!(zero.generation, 0);
    assert_eq!(zero.manifest_sha256, None);
    assert_eq!(zero.head_etag, None);

    f.generation();
    let generation = f.read(
        "SELECT * FROM chunk_generations WHERE generation = 1",
        &[],
        GenerationRow::from_row,
    );
    assert_eq!(generation.file_key, "s3drive/data/f1");
    assert_eq!(generation.generation, 1);
    assert_eq!(
        generation.manifest_key,
        ".s3drive/chunks/manifests/r/1.cbor"
    );
    assert_eq!(generation.manifest_sha256, SHA_HEX);
    assert_eq!(generation.size, 1234);
    assert_eq!(generation.chunk_size, 4);
    assert_eq!(generation.chunk_count, 2);
    assert_eq!(generation.parent_generation, None);
    assert_eq!(generation.created_at_ms, 10);

    f.exec(
        "INSERT INTO chunk_refs(file_key, generation, chunk_index, chunk_id, size, checksum,
             encoding, blocks_digest)
         VALUES ('s3drive/data/f1', 1, 0, ?1, 1234, 'sha256:AAAA', 'ec-4-2', ?2)",
        params![CHUNK_ID, DIGEST_HEX],
    );
    let reference = f.read(
        "SELECT * FROM chunk_refs WHERE chunk_index = 0",
        &[],
        ChunkRefRow::from_row,
    );
    assert_eq!(reference.file_key, "s3drive/data/f1");
    assert_eq!(reference.generation, 1);
    assert_eq!(reference.chunk_index, 0);
    assert_eq!(reference.chunk_id.as_str(), CHUNK_ID);
    assert_eq!(reference.size, 1234);
    assert_eq!(reference.checksum.to_string(), "sha256:AAAA");
    assert_eq!(reference.encoding, ChunkEncoding::Ec42);
    assert_eq!(reference.blocks_digest, DIGEST_HEX);
}

#[test]
fn piece_journal_round_trips_with_and_without_sides() {
    let f = Fixture::new("pool-model-journal");
    f.exec(
        "INSERT INTO piece_journal(op, chunk_id, piece_index, src_member, src_physical,
             src_etag, dst_member, dst_physical, bytes, checksum, state, attempts,
             created_at_ms, touched_at_ms, detail)
         VALUES ('move_piece', ?1, 2, 'aws', 's3drive/chunks/e/aa/x/2', '\"e1\"', 'r2',
             's3drive/chunks/e/aa/y/2', 512, 'sha256:BBBB', 'applied', 2, 100, 200,
             '{\"note\":\"x\"}')",
        params![CHUNK_ID],
    );
    let row = f.read(
        "SELECT * FROM piece_journal WHERE seq = 1",
        &[],
        PieceIntentRow::from_row,
    );
    assert_eq!(row.seq, 1);
    assert_eq!(row.op, PieceOp::MovePiece);
    assert!(row.op.needs_dst_physical());
    assert_eq!(row.chunk_id.as_str(), CHUNK_ID);
    assert_eq!(row.piece_index, 2);
    assert_eq!(row.src_member.as_deref(), Some("aws"));
    assert_eq!(row.src_physical.as_deref(), Some("s3drive/chunks/e/aa/x/2"));
    assert_eq!(row.src_etag.as_deref(), Some("\"e1\""));
    assert_eq!(row.dst_member.as_deref(), Some("r2"));
    assert_eq!(row.dst_physical.as_deref(), Some("s3drive/chunks/e/aa/y/2"));
    assert_eq!(row.bytes, 512);
    assert_eq!(row.checksum.to_string(), "sha256:BBBB");
    assert_eq!(row.state, PieceIntentState::Applied);
    assert!(!row.state.is_terminal());
    assert_eq!(row.attempts, 2);
    assert_eq!(row.created_at_ms, 100);
    assert_eq!(row.touched_at_ms, 200);
    assert_eq!(row.detail.as_deref(), Some("{\"note\":\"x\"}"));

    // defaults: piece_index 0, attempts 0, no sides, no detail
    f.exec(
        "INSERT INTO piece_journal(op, chunk_id, bytes, checksum, state, created_at_ms,
             touched_at_ms)
         VALUES ('delete_piece', ?1, 256, 'sha256:CCCC', 'committed', 100, 200)",
        params![CHUNK_ID],
    );
    let deletion = f.read(
        "SELECT * FROM piece_journal WHERE seq = 2",
        &[],
        PieceIntentRow::from_row,
    );
    assert_eq!(deletion.op, PieceOp::DeletePiece);
    assert!(!deletion.op.needs_dst_physical());
    assert_eq!(deletion.piece_index, 0);
    assert_eq!(deletion.src_member, None);
    assert_eq!(deletion.src_physical, None);
    assert_eq!(deletion.src_etag, None);
    assert_eq!(deletion.dst_member, None);
    assert_eq!(deletion.dst_physical, None);
    assert_eq!(deletion.attempts, 0);
    assert_eq!(deletion.detail, None);
    assert!(deletion.state.is_terminal());
}

#[test]
fn transaction_and_its_chunks_round_trip() {
    let f = Fixture::new("pool-model-txn");
    f.txn();
    let row = f.read(
        "SELECT * FROM chunk_transactions WHERE id = 'txn-1'",
        &[],
        ChunkTxnRow::from_row,
    );
    assert_eq!(row.id, "txn-1");
    assert_eq!(row.kind, TxnKind::Put);
    assert_eq!(row.file_key, "s3drive/data/f1");
    assert_eq!(row.file_ref.as_str(), ref_of("s3drive/data/f1"));
    assert_eq!(row.upload_id, None);
    assert_eq!(row.base_generation, 0);
    assert_eq!(row.new_generation, 1);
    assert_eq!(row.state, TxnState::Prepare);
    assert!(!row.state.is_terminal());
    assert_eq!(row.chunk_size, 4);
    assert_eq!(row.size, 1234);
    assert_eq!(row.manifest_key, None);
    assert_eq!(row.manifest_sha256, None);
    assert_eq!(row.control_etag, None);
    assert_eq!(row.detail, None);
    assert_eq!(row.created_at_ms, 10);
    assert_eq!(row.touched_at_ms, 20);

    // the full shape with a manifest, upload id and etag in place
    f.exec(
        "INSERT INTO chunk_transactions(id, kind, file_key, file_ref, upload_id,
             base_generation, new_generation, state, chunk_size, size, manifest_key,
             manifest_sha256, control_etag, detail, created_at_ms, touched_at_ms)
         VALUES ('txn-2', 'multipart', 's3drive/data/f1', ?1, 'chk1:up1', 1, 2, 'commit',
             16777216, 2048, '.s3drive/chunks/manifests/r/2.cbor', ?2, '\"head\"', '{}',
             30, 40)",
        params![ref_of("s3drive/data/f1"), SHA_HEX],
    );
    let full = f.read(
        "SELECT * FROM chunk_transactions WHERE id = 'txn-2'",
        &[],
        ChunkTxnRow::from_row,
    );
    assert_eq!(full.kind, TxnKind::Multipart);
    assert_eq!(full.upload_id.as_deref(), Some("chk1:up1"));
    assert_eq!(full.new_generation, 2);
    assert_eq!(full.state, TxnState::Commit);
    assert_eq!(
        full.manifest_key.as_deref(),
        Some(".s3drive/chunks/manifests/r/2.cbor")
    );
    assert_eq!(full.manifest_sha256.as_deref(), Some(SHA_HEX));
    assert_eq!(full.control_etag.as_deref(), Some("\"head\""));
    assert_eq!(full.detail.as_deref(), Some("{}"));

    f.exec(
        "INSERT INTO chunk_txn_chunks(txn_id, chunk_index, chunk_id, size, checksum, encoding,
             copies, state)
         VALUES ('txn-1', 1, ?1, 1234, 'sha256:AAAA', 'ec-4-2', 1, 'uploaded')",
        params![CHUNK_ID],
    );
    let chunk = f.read(
        "SELECT * FROM chunk_txn_chunks WHERE txn_id = 'txn-1'",
        &[],
        TxnChunkRow::from_row,
    );
    assert_eq!(chunk.txn_id, "txn-1");
    assert_eq!(chunk.chunk_index, 1);
    assert_eq!(chunk.chunk_id.as_str(), CHUNK_ID);
    assert_eq!(chunk.size, 1234);
    assert_eq!(chunk.checksum.to_string(), "sha256:AAAA");
    assert_eq!(chunk.encoding, ChunkEncoding::Ec42);
    assert_eq!(chunk.copies, 1);
    assert_eq!(chunk.state, TxnChunkState::Uploaded);
}

#[test]
fn upload_parts_and_upload_chunks_round_trip() {
    let f = Fixture::new("pool-model-upload");
    f.upload();
    let upload = f.read(
        "SELECT * FROM chunk_uploads WHERE upload_id = 'chk1:up1'",
        &[],
        ChunkUploadRow::from_row,
    );
    assert_eq!(upload.upload_id, "chk1:up1");
    assert_eq!(upload.file_key, "s3drive/data/f1");
    assert_eq!(upload.file_ref.as_str(), ref_of("s3drive/data/f1"));
    assert_eq!(upload.base_generation, 0);
    assert_eq!(upload.new_generation, 1);
    assert_eq!(upload.base_etag, None);
    assert_eq!(upload.chunk_size, 4);
    assert_eq!(upload.protection, Protection::Single);
    assert_eq!(upload.state, UploadState::Open);
    assert!(!upload.state.is_terminal());
    assert_eq!(upload.bytes_received, 0);
    assert_eq!(upload.chunks_finalized, 0);
    assert_eq!(upload.spool_dir, None);
    assert_eq!(upload.created_at_ms, 10);
    assert_eq!(upload.touched_at_ms, 20);

    f.exec(
        "INSERT INTO chunk_uploads(upload_id, file_key, file_ref, base_generation,
             new_generation, base_etag, chunk_size, protection, state, bytes_received,
             chunks_finalized, spool_dir, created_at_ms, touched_at_ms)
         VALUES ('chk1:up2', 's3drive/data/f2', ?1, 2, 3, '\"prev\"', 16777216, 'mirror-2',
             'completed', 4096, 4, 'C:/data/spool/chk1:up2', 100, 200)",
        params![ref_of("s3drive/data/f2")],
    );
    let full = f.read(
        "SELECT * FROM chunk_uploads WHERE upload_id = 'chk1:up2'",
        &[],
        ChunkUploadRow::from_row,
    );
    assert_eq!(full.base_etag.as_deref(), Some("\"prev\""));
    assert_eq!(full.protection, Protection::Mirror2);
    assert_eq!(full.state, UploadState::Completed);
    assert!(full.state.is_terminal());
    assert_eq!(full.bytes_received, 4096);
    assert_eq!(full.chunks_finalized, 4);
    assert_eq!(full.spool_dir.as_deref(), Some("C:/data/spool/chk1:up2"));

    f.exec(
        "INSERT INTO chunk_upload_parts(upload_id, part_number, etag, size, checksum,
             received_at_ms)
         VALUES ('chk1:up1', 7, 'p-abcdef0123456789', 1024, 'sha256:DDDD', 55)",
        [],
    );
    let part = f.read(
        "SELECT * FROM chunk_upload_parts WHERE part_number = 7",
        &[],
        UploadPartRow::from_row,
    );
    assert_eq!(part.upload_id, "chk1:up1");
    assert_eq!(part.part_number, 7);
    assert_eq!(part.etag, "p-abcdef0123456789");
    assert_eq!(part.size, 1024);
    assert_eq!(part.checksum.to_string(), "sha256:DDDD");
    assert_eq!(part.received_at_ms, 55);

    f.exec(
        "INSERT INTO chunk_upload_chunks(upload_id, chunk_index, chunk_id, size, checksum,
             encoding, copies)
         VALUES ('chk1:up1', 3, ?1, 1234, 'sha256:AAAA', 'raw', 2)",
        params![CHUNK_ID],
    );
    let chunk = f.read(
        "SELECT * FROM chunk_upload_chunks WHERE chunk_index = 3",
        &[],
        UploadChunkRow::from_row,
    );
    assert_eq!(chunk.upload_id, "chk1:up1");
    assert_eq!(chunk.chunk_index, 3);
    assert_eq!(chunk.chunk_id.as_str(), CHUNK_ID);
    assert_eq!(chunk.size, 1234);
    assert_eq!(chunk.checksum.to_string(), "sha256:AAAA");
    assert_eq!(chunk.encoding, ChunkEncoding::Raw);
    assert_eq!(chunk.copies, 2);
}

#[test]
fn snapshot_refs_and_gc_candidates_round_trip() {
    let f = Fixture::new("pool-model-snapshot");
    f.file();
    f.generation();
    f.snapshot();
    f.exec(
        "INSERT INTO chunk_snapshots(id, name, state, record_key, created_at_ms)
         VALUES ('snap-2', NULL, 'deleting', '.s3drive/chunks/snapshots/snap-2.json', 20)",
        [],
    );
    let snapshot = f.read(
        "SELECT * FROM chunk_snapshots WHERE id = 'snap-1'",
        &[],
        SnapshotRow::from_row,
    );
    assert_eq!(snapshot.id, "snap-1");
    assert_eq!(snapshot.name.as_deref(), Some("before"));
    assert_eq!(snapshot.state, SnapshotState::Active);
    assert_eq!(snapshot.record_key, ".s3drive/chunks/snapshots/snap-1.json");
    assert_eq!(snapshot.created_at_ms, 10);
    let unnamed = f.read(
        "SELECT * FROM chunk_snapshots WHERE id = 'snap-2'",
        &[],
        SnapshotRow::from_row,
    );
    assert_eq!(unnamed.name, None);
    assert_eq!(unnamed.state, SnapshotState::Deleting);

    f.exec(
        "INSERT INTO chunk_snapshot_refs(snapshot_id, file_key, generation, manifest_sha256)
         VALUES ('snap-1', 's3drive/data/f1', 1, ?1)",
        params![SHA_HEX],
    );
    let reference = f.read(
        "SELECT * FROM chunk_snapshot_refs WHERE snapshot_id = 'snap-1'",
        &[],
        SnapshotRefRow::from_row,
    );
    assert_eq!(reference.snapshot_id, "snap-1");
    assert_eq!(reference.file_key, "s3drive/data/f1");
    assert_eq!(reference.generation, 1);
    assert_eq!(reference.manifest_sha256, SHA_HEX);

    f.chunk(CHUNK_ID);
    f.exec(
        "INSERT INTO chunk_gc_candidates(chunk_id, marked_at_ms, last_check_ms, attempts,
             bytes_estimate)
         VALUES (?1, 100, 200, 3, 1234)",
        params![CHUNK_ID],
    );
    let candidate = f.read(
        "SELECT * FROM chunk_gc_candidates WHERE chunk_id = ?1",
        &[&CHUNK_ID],
        GcCandidateRow::from_row,
    );
    assert_eq!(candidate.chunk_id.as_str(), CHUNK_ID);
    assert_eq!(candidate.marked_at_ms, 100);
    assert_eq!(candidate.last_check_ms, Some(200));
    assert_eq!(candidate.attempts, 3);
    assert_eq!(candidate.bytes_estimate, 1234);

    f.chunk(OTHER_CHUNK_ID);
    f.exec(
        "INSERT INTO chunk_gc_candidates(chunk_id, marked_at_ms) VALUES (?1, 300)",
        params![OTHER_CHUNK_ID],
    );
    let fresh = f.read(
        "SELECT * FROM chunk_gc_candidates WHERE chunk_id = ?1",
        &[&OTHER_CHUNK_ID],
        GcCandidateRow::from_row,
    );
    assert_eq!(fresh.last_check_ms, None);
    assert_eq!(fresh.attempts, 0);
    assert_eq!(fresh.bytes_estimate, 0);
}

#[test]
fn reused_state_rows_carry_the_chunk_columns() {
    let f = Fixture::new("pool-model-state");
    f.chunk(CHUNK_ID);
    let reservation_id = "6f9619ff-8b86-4d01-b42d-00cf4fc964ff";
    f.exec(
        "INSERT INTO reservations(id, member_id, object_key, chunk_id, piece_index, seq,
             bytes, created_at_ms, touched_at_ms)
         VALUES (?1, 'aws', '', ?2, 2, 7, 512, 10, 20)",
        params![reservation_id, CHUNK_ID],
    );
    let reservation = f.read(
        "SELECT * FROM reservations WHERE id = ?1",
        &[&reservation_id],
        ReservationRow::from_row,
    );
    assert_eq!(reservation.id, reservation_id);
    assert_eq!(reservation.member_id, "aws");
    assert_eq!(reservation.object_key, "");
    assert_eq!(reservation.chunk_id.as_str(), CHUNK_ID);
    assert_eq!(reservation.piece_index, 2);
    assert_eq!(reservation.seq, Some(7));
    assert_eq!(reservation.bytes, 512);
    assert_eq!(reservation.created_at_ms, 10);
    assert_eq!(reservation.touched_at_ms, 20);

    // an old whole-object row carries an empty chunk id and is not a chunk
    // reservation: the mapper refuses it instead of inventing a chunk
    f.exec(
        "INSERT INTO reservations(id, member_id, object_key, seq, bytes, created_at_ms,
             touched_at_ms)
         VALUES ('res-old', 'aws', 'ns/old.txt', NULL, 7, 10, 11)",
        [],
    );
    let error = query_err(
        &f.db,
        "SELECT * FROM reservations WHERE id = 'res-old'",
        &[],
        ReservationRow::from_row,
    );
    match error {
        FederationError::CorruptRow { table, .. } => assert_eq!(table, "reservations"),
        other => panic!("expected CorruptRow, got {other}"),
    }

    // a piece index past 5 is refused even if a hand-edited row got in
    f.db.pragma_update(None, "ignore_check_constraints", "ON")
        .unwrap();
    f.exec(
        "UPDATE reservations SET piece_index = 6 WHERE id = ?1",
        params![reservation_id],
    );
    let error = query_err(
        &f.db,
        "SELECT * FROM reservations WHERE id = ?1",
        &[&reservation_id],
        ReservationRow::from_row,
    );
    assert!(error.to_string().contains("piece_index 6"), "{error}");

    // placement_counters: both the v2 object count and the chunk piece count
    f.exec(
        "INSERT INTO placement_counters(member_id, objects, pieces, last_placed_ms)
         VALUES ('aws', 3, 9, 100)",
        [],
    );
    let counter = f.read(
        "SELECT * FROM placement_counters WHERE member_id = 'aws'",
        &[],
        PlacementCounterRow::from_row,
    );
    assert_eq!(counter.member_id, "aws");
    assert_eq!(counter.objects, 3);
    assert_eq!(counter.pieces, 9);
    assert_eq!(counter.last_placed_ms, Some(100));
    f.exec("DELETE FROM placement_counters WHERE member_id = 'aws'", []);

    // counters_daily: the rollup's files count next to the v2 object count
    f.exec(
        "INSERT INTO counters_daily(day, member_id, puts, gets, deletes, bytes_written,
             bytes_read, logical_bytes, objects, files, physical_sampled)
         VALUES ('2026-12-24', 'aws', 3, 5, 1, 300, 500, 2048, 1, 4, 4096)",
        [],
    );
    let daily = f.read(
        "SELECT * FROM counters_daily WHERE day = '2026-12-24'",
        &[],
        DailyCounterRow::from_row,
    );
    assert_eq!(daily.day, "2026-12-24");
    assert_eq!(daily.member_id, "aws");
    assert_eq!(daily.puts, 3);
    assert_eq!(daily.gets, 5);
    assert_eq!(daily.deletes, 1);
    assert_eq!(daily.bytes_written, 300);
    assert_eq!(daily.bytes_read, 500);
    assert_eq!(daily.logical_bytes, 2048);
    assert_eq!(daily.objects, 1);
    assert_eq!(daily.files, 4);
    assert_eq!(daily.physical_sampled, 4096);

    // an old-style insert reads the chunk columns as their defaults
    f.exec(
        "INSERT INTO counters_daily(day, member_id, puts) VALUES ('2026-12-25', 'aws', 2)",
        [],
    );
    let old = f.read(
        "SELECT * FROM counters_daily WHERE day = '2026-12-25'",
        &[],
        DailyCounterRow::from_row,
    );
    assert_eq!(old.puts, 2);
    assert_eq!(old.files, 0);
    assert_eq!(old.objects, 0);

    // a day that is not YYYY-MM-DD is a corrupt row, not a silent pass
    f.exec(
        "INSERT INTO counters_daily(day, member_id) VALUES ('2026/12/24', 'aws')",
        [],
    );
    let error = query_err(
        &f.db,
        "SELECT * FROM counters_daily WHERE day = '2026/12/24'",
        &[],
        DailyCounterRow::from_row,
    );
    assert!(error.to_string().contains("YYYY-MM-DD"), "{error}");
}

#[test]
fn closed_ids_cannot_be_deserialised_past_parse() {
    let id = ChunkId::parse(CHUNK_ID).unwrap();
    let json = serde_json::to_string(&id).unwrap();
    assert_eq!(json, format!("\"{CHUNK_ID}\""));
    assert_eq!(serde_json::from_str::<ChunkId>(&json).unwrap(), id);

    let reference = FileRef::parse(FILE_REF).unwrap();
    let json = serde_json::to_string(&reference).unwrap();
    assert_eq!(json, format!("\"{FILE_REF}\""));
    assert_eq!(serde_json::from_str::<FileRef>(&json).unwrap(), reference);

    let bads = [
        "..".to_owned(),
        ".s3drive/chunks".to_owned(),
        "A".repeat(64),
        "a".repeat(63),
        "a".repeat(65),
        "g".repeat(64),
        ".".repeat(64),
        String::new(),
    ];
    for bad in &bads {
        let text = serde_json::to_string(bad).unwrap();
        let error = serde_json::from_str::<ChunkId>(&text).unwrap_err();
        assert!(
            error.to_string().contains("64 lowercase hex"),
            "ChunkId accepted or misreported {bad:?}: {error}"
        );
        let error = serde_json::from_str::<FileRef>(&text).unwrap_err();
        assert!(
            error.to_string().contains("64 lowercase hex"),
            "FileRef accepted or misreported {bad:?}: {error}"
        );
    }
}

#[test]
fn file_keys_refuse_the_reserved_and_chunk_prefixes() {
    assert!(validate_file_key("s3drive/data/f1").is_ok());
    assert!(validate_file_key("foreign/aws/some key.bin").is_ok());
    for bad in [
        ".s3drive",
        ".s3drive/x",
        ".s3drive/chunks/heads/r.json",
        "s3drive/chunks/r/aa/x",
        "s3drive/chunks/e/aa/x/0",
    ] {
        let error = validate_file_key(bad).unwrap_err();
        assert!(
            matches!(
                error,
                FederationError::InvalidKey {
                    field: "file key",
                    ..
                }
            ),
            "{bad:?} accepted: {error}"
        );
    }
    assert!(validate_file_key("bad\nkey").is_err());
    assert!(validate_file_key("").is_err());

    // the row mapper applies the same rule: a hand-edited file row naming the
    // control plane is refused with the escaped key, not half-read
    let f = Fixture::new("pool-model-file-prefix");
    f.exec(
        "INSERT INTO chunk_files(file_key, file_ref, generation, size, chunk_size, state,
             created_at_ms, modified_at_ms)
         VALUES ('.s3drive/heads/r.json', ?1, 0, 0, 4, 'live', 10, 10)",
        params![ref_of(".s3drive/heads/r.json")],
    );
    let error = query_err(
        &f.db,
        "SELECT * FROM chunk_files WHERE file_key = '.s3drive/heads/r.json'",
        &[],
        FileRow::from_row,
    );
    match error {
        FederationError::CorruptRow { table, reason, .. } => {
            assert_eq!(table, "chunk_files");
            assert!(reason.contains("control prefix"), "{reason}");
        }
        other => panic!("expected CorruptRow, got {other}"),
    }
}

#[test]
fn the_row_types_ride_the_existing_catalog_doors() {
    let mut f = Fixture::new("pool-model-doors");
    // the deferred write door, with the crate's own error type
    f.catalog
        .write(|tx| {
            tx.execute(
                "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size,
                     block_digests, ready, created_at_ms)
                 VALUES (?1, 1234, 'sha256:AAAA', 'raw', 1, 1048576, ?2, 1, 11)",
                params![CHUNK_ID, vec![0xAB_u8; 32]],
            )?;
            Ok::<(), FederationError>(())
        })
        .unwrap();
    let row = f
        .catalog
        .read(|conn| {
            query_one(
                conn,
                "SELECT * FROM chunks WHERE id = ?1",
                &[&CHUNK_ID],
                ChunkRow::from_row,
            )
        })
        .unwrap();
    assert_eq!(row.id.as_str(), CHUNK_ID);

    // a refused transaction leaves no half-written row behind
    let refused = f.catalog.write(|tx| {
        tx.execute(
            "INSERT INTO chunk_files(file_key, file_ref, generation, size, chunk_size,
                 manifest_sha256, state, created_at_ms, modified_at_ms)
             VALUES ('s3drive/data/rolled-back', ?1, 1, 4, 4, ?2, 'live', 10, 10)",
            params![ref_of("s3drive/data/rolled-back"), SHA_HEX],
        )?;
        Err::<(), FederationError>(FederationError::CorruptRow {
            table: "chunk_files",
            id: "test".to_owned(),
            reason: "the test said no".to_owned(),
        })
    });
    assert!(refused.is_err());
    let rolled_back: i64 = f
        .catalog
        .read(|conn| Ok(conn.query_row("SELECT COUNT(*) FROM chunk_files", [], |row| row.get(0))?))
        .unwrap();
    assert_eq!(rolled_back, 0);

    // the immediate door commits, and the row reads back through a model mapper
    f.catalog
        .write_immediate(|tx| {
            tx.execute(
                "INSERT INTO chunk_files(file_key, file_ref, generation, size, chunk_size,
                     manifest_sha256, state, created_at_ms, modified_at_ms)
                 VALUES ('s3drive/data/f1', ?1, 1, 4, 4, ?2, 'live', 10, 10)",
                params![ref_of("s3drive/data/f1"), SHA_HEX],
            )?;
            Ok::<(), FederationError>(())
        })
        .unwrap();
    let file = f
        .catalog
        .read(|conn| {
            query_one(
                conn,
                "SELECT * FROM chunk_files WHERE file_key = 's3drive/data/f1'",
                &[],
                FileRow::from_row,
            )
        })
        .unwrap();
    assert_eq!(file.file_ref.as_str(), ref_of("s3drive/data/f1"));
}

#[test]
fn enum_spellings_match_the_schema() {
    assert_eq!(ChunkEncoding::Raw.as_str(), "raw");
    assert_eq!(ChunkEncoding::Ec42.as_str(), "ec-4-2");
    assert_eq!(PieceRole::Primary.as_str(), "primary");
    assert_eq!(PieceRole::Replica.as_str(), "replica");
    assert_eq!(PieceRole::Shard.as_str(), "shard");
    assert_eq!(PieceState::Present.as_str(), "present");
    assert_eq!(PieceState::Unverified.as_str(), "unverified");
    assert_eq!(PieceState::Missing.as_str(), "missing");
    assert_eq!(PieceState::Stale.as_str(), "stale");
    assert_eq!(FileState::Live.as_str(), "live");
    assert_eq!(FileState::Deleted.as_str(), "deleted");
    assert_eq!(PieceOp::WritePiece.as_str(), "write_piece");
    assert_eq!(PieceOp::MovePiece.as_str(), "move_piece");
    assert_eq!(PieceOp::DeletePiece.as_str(), "delete_piece");
    assert_eq!(PieceOp::RepairPiece.as_str(), "repair_piece");
    assert_eq!(PieceIntentState::Pending.as_str(), "pending");
    assert_eq!(PieceIntentState::Applied.as_str(), "applied");
    assert_eq!(PieceIntentState::Committed.as_str(), "committed");
    assert_eq!(PieceIntentState::Failed.as_str(), "failed");
    assert_eq!(PieceIntentState::Abandoned.as_str(), "abandoned");
    assert_eq!(TxnKind::Put.as_str(), "put");
    assert_eq!(TxnKind::Multipart.as_str(), "multipart");
    assert_eq!(TxnKind::Delete.as_str(), "delete");
    assert_eq!(TxnKind::Copy.as_str(), "copy");
    assert_eq!(TxnState::Prepare.as_str(), "prepare");
    assert_eq!(TxnState::Generate.as_str(), "generate");
    assert_eq!(TxnState::Upload.as_str(), "upload");
    assert_eq!(TxnState::Verify.as_str(), "verify");
    assert_eq!(TxnState::Commit.as_str(), "commit");
    assert_eq!(TxnState::Complete.as_str(), "complete");
    assert_eq!(TxnState::Aborted.as_str(), "aborted");
    assert!(TxnState::Complete.is_terminal());
    assert!(TxnState::Aborted.is_terminal());
    assert!(!TxnState::Commit.is_terminal());
    assert_eq!(TxnChunkState::Planned.as_str(), "planned");
    assert_eq!(TxnChunkState::Uploaded.as_str(), "uploaded");
    assert_eq!(TxnChunkState::Verified.as_str(), "verified");
    assert_eq!(TxnChunkState::Reused.as_str(), "reused");
    assert_eq!(Protection::Single.as_str(), "single");
    assert_eq!(Protection::Mirror2.as_str(), "mirror-2");
    assert_eq!(Protection::Ec42.as_str(), "ec-4-2");
    assert_eq!(UploadState::Open.as_str(), "open");
    assert_eq!(UploadState::Completed.as_str(), "completed");
    assert_eq!(UploadState::Aborted.as_str(), "aborted");
    assert_eq!(SnapshotState::Active.as_str(), "active");
    assert_eq!(SnapshotState::Deleting.as_str(), "deleting");
}

#[test]
fn chunk_ids_and_file_refs_are_closed_and_escaped() {
    let id = ChunkId::parse(CHUNK_ID).unwrap();
    assert_eq!(id.as_str(), CHUNK_ID);
    assert_eq!(id.to_string(), CHUNK_ID);
    assert_eq!(CHUNK_ID.parse::<ChunkId>().unwrap(), id);
    assert_eq!(
        ChunkId::parse(OTHER_CHUNK_ID).unwrap(),
        OTHER_CHUNK_ID.parse().unwrap()
    );

    let reference = FileRef::parse(FILE_REF).unwrap();
    assert_eq!(reference.as_str(), FILE_REF);
    assert_eq!(reference.to_string(), FILE_REF);
    assert_eq!(FILE_REF.parse::<FileRef>().unwrap(), reference);

    for bad in [
        String::new(),
        "a".repeat(63),
        "a".repeat(65),
        "A".repeat(64),
        "g".repeat(64),
        "a".repeat(63) + "/",
        "a".repeat(63) + "\n",
    ] {
        let error = ChunkId::parse(&bad).unwrap_err();
        assert!(
            matches!(
                error,
                FederationError::InvalidKey {
                    field: "chunk id",
                    ..
                }
            ),
            "{bad:?} accepted as {error}"
        );
        let text = error.to_string();
        assert!(!text.contains('\n'), "escaped: {text}");
        let error = FileRef::parse(&bad).unwrap_err();
        assert!(
            matches!(
                error,
                FederationError::InvalidKey {
                    field: "file ref",
                    ..
                }
            ),
            "{bad:?} accepted as {error}"
        );
    }

    // the error carries the escaped value, never a raw control character
    let error = ChunkId::parse("evil\r\nfake log line").unwrap_err();
    let text = error.to_string();
    assert!(!text.contains('\n'), "{text}");
    assert!(text.contains("\\r"), "{text}");

    assert!(validate_hex64("chunk id", CHUNK_ID).is_ok());
    for bad in [
        "".to_owned(),
        "a".repeat(63),
        "A".repeat(64),
        "z".repeat(64),
    ] {
        assert!(validate_hex64("chunk id", &bad).is_err(), "{bad:?}");
    }
    // the shared key validator still refuses empty, long and control-bearing keys
    assert!(validate_key("file key", "s3drive/data/f1").is_ok());
    assert!(validate_key("file key", "bad\nkey").is_err());
    assert!(validate_key("file key", &"k".repeat(1025)).is_err());
}
