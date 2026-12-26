//! Provenance invariants of the chunk catalog (security M3/M5):
//!
//! - every door that names a file, generation, upload or snapshot ref derives
//!   `file_ref = blake3(file_key)` and refuses a row or argument that spells
//!   another reference (and a tampered row is a `CorruptRow` on read);
//! - every piece row re-derives its `physical_key` from `(chunk_id, shard)` and
//!   its `key_digest`/`endpoint_fingerprint` from the `members`, `chunks` and
//!   `pool_state` rows; a forged string is a typed refusal before any write and
//!   a `CorruptRow` on read;
//! - `validate_key`/`validate_file_key` refuse traversal, backslashes, empty
//!   segments and over-long keys while keeping legitimate keys.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use rusqlite::params;
use s3drive_catalog::pool::model::{
    ChunkEncoding, ChunkId, FileRef, PieceRole, PieceState, Protection, validate_file_key,
};
use s3drive_catalog::pool::snapshots::{
    NewSnapshot, NewSnapshotRef, SnapshotError, create_snapshot, snapshot_add_ref,
};
use s3drive_catalog::pool::uploads::{NewUpload, UploadError, create_upload, upload_get};
use s3drive_catalog::pool::{
    Checksum, ChunksError, FederationError, FileTombstone, FilesError, GenerationCommit, NewChunk,
    NewPiece, PieceStateMark, PieceSwap, PoolCatalog, PoolMeta, chunk_insert, commit_generation,
    file_get, piece_mark_state, piece_swap_member, piece_upsert, pieces_of_chunk, tombstone_file,
};
use s3drive_testkit::TestDir;

const POOL: &str = "test-pool";
const MEMBERS: [&str; 2] = ["aws", "gcs"];
const CHUNK: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const OTHER_CHUNK: &str = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
const SHA_HEX: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

fn chunk_id(hex: &str) -> ChunkId {
    ChunkId::parse(hex).unwrap()
}

fn checksum() -> Checksum {
    Checksum::parse("sha256:AAAA").unwrap()
}

fn prefix(member: &str) -> String {
    format!("data/{member}/")
}

fn endpoint(member: &str) -> String {
    format!("https://{member}.example")
}

/// The frozen T24 field encoding: big-endian u64 length then the bytes.
fn field(out: &mut Vec<u8>, bytes: &[u8]) {
    let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
}

fn hex_string(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// The frozen T24 key digest over an arbitrary prefix/pool/chunk/shard tuple.
fn digest_with(prefix: &str, pool: &str, chunk_hex: &str, shard: Option<u8>) -> String {
    let mut input = Vec::new();
    field(&mut input, b"s3drive piece key v1");
    field(&mut input, prefix.as_bytes());
    field(&mut input, pool.as_bytes());
    field(&mut input, chunk_hex.as_bytes());
    match shard {
        None => input.push(0),
        Some(index) => {
            input.push(1);
            input.push(index);
        }
    }
    format!("blake3:{}", hex_string(blake3::hash(&input).as_bytes()))
}

/// An independent copy of the frozen T24 `piece_key_digest` formula.
fn key_digest(id: &ChunkId, shard: Option<u8>, member: &str) -> String {
    digest_with(&prefix(member), POOL, id.as_str(), shard)
}

/// The frozen T24 endpoint fingerprint over arbitrary member facts.
fn fingerprint_with(member: &str, endpoint: &str, bucket: &str, prefix: &str) -> String {
    use sha2::Digest as _;
    let mut input = Vec::new();
    field(&mut input, b"s3drive piece endpoint v1");
    field(&mut input, member.as_bytes());
    field(&mut input, endpoint.as_bytes());
    field(&mut input, bucket.as_bytes());
    field(&mut input, prefix.as_bytes());
    format!("sha256:{}", hex_string(&sha2::Sha256::digest(&input)))
}

/// An independent copy of the frozen T24 `member_endpoint_fingerprint` formula.
fn fingerprint(member: &str) -> String {
    fingerprint_with(member, &endpoint(member), "pool", &prefix(member))
}

fn canonical_key(id: &ChunkId, shard: Option<u8>) -> String {
    let pool_id = s3drive_pool::ChunkId::parse(id.as_str()).unwrap();
    s3drive_pool::chunk_object_key(&pool_id, shard)
        .unwrap()
        .as_str()
        .to_owned()
}

/// A 64-hex body with the given prefix (well-formed but never the right derivation).
fn fake_hex(prefix: &str, fill: char) -> String {
    format!("{prefix}{}", fill.to_string().repeat(64))
}

/// `blake3(file_key)` in the closed `FileRef` type (the same derivation the
/// catalog doors apply).
fn of_key(key: &str) -> FileRef {
    use std::fmt::Write as _;
    let digest = blake3::hash(key.as_bytes());
    let mut hex = String::with_capacity(64);
    for byte in digest.as_bytes() {
        let _ = write!(hex, "{byte:02x}");
    }
    FileRef::parse(&hex).unwrap()
}

/// An honest piece row carrying the derived physical key, key digest and
/// endpoint fingerprint for `(id, index, role, member)`.
fn piece(id: &ChunkId, index: u8, role: PieceRole, member: &str) -> NewPiece {
    let shard = (role == PieceRole::Shard).then_some(index);
    NewPiece {
        chunk_id: id.clone(),
        piece_index: index,
        role,
        member_id: member.to_owned(),
        physical_key: canonical_key(id, shard),
        key_digest: key_digest(id, shard, member),
        endpoint_fingerprint: fingerprint(member),
        checksum: checksum(),
        member_etag: Some("\"e1\"".to_owned()),
        member_size: None,
        state: PieceState::Unverified,
        verified_at_ms: None,
        written_at_ms: 2_000,
    }
}

struct Fixture {
    catalog: PoolCatalog,
    _dir: TestDir,
}

impl Fixture {
    fn new(tag: &str) -> Self {
        let dir = TestDir::new(tag);
        let path = dir.join("catalog.db");
        let mut catalog = PoolCatalog::open(&path, PoolMeta::new(POOL), 1_000).unwrap();
        for (index, member) in MEMBERS.into_iter().enumerate() {
            catalog
                .write_immediate(|tx| {
                    tx.execute(
                        "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode,
                             weight, capacity_limit, failure_domain, health, lifecycle,
                             health_at_ms, added_at_ms, detached_at_ms)
                         VALUES (?1, 's3', ?2, 'eu', 'pool', ?3, 'managed', 1, NULL, ?4,
                             'healthy', 'attached', NULL, ?5, NULL)",
                        params![
                            member,
                            endpoint(member),
                            prefix(member),
                            format!("domain-{index}"),
                            10 + index as i64
                        ],
                    )?;
                    Ok::<_, FederationError>(())
                })
                .unwrap();
        }
        Self { catalog, _dir: dir }
    }

    fn chunk(&mut self, hex: &str, size: u64, encoding: ChunkEncoding, copies: u8) {
        let blocks = size.div_ceil(1_048_576) as usize;
        let chunk = NewChunk::new(
            chunk_id(hex),
            size,
            checksum(),
            encoding,
            copies,
            vec![0xAB_u8; blocks * 32],
            1_000,
        );
        self.catalog
            .write_immediate(|tx| chunk_insert(tx, chunk.clone()))
            .unwrap();
    }

    fn upsert(&mut self, piece: NewPiece) -> Result<(), ChunksError> {
        self.catalog
            .write_immediate(|tx| piece_upsert(tx, piece.clone()))
    }

    fn pieces(
        &self,
        id: &ChunkId,
    ) -> Result<Vec<s3drive_catalog::pool::PieceRow>, FederationError> {
        self.catalog.read(|conn| pieces_of_chunk(conn, id))
    }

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

    fn commit(
        &mut self,
        key: &str,
        file_ref: FileRef,
        base: u64,
        manifest: &str,
    ) -> Result<s3drive_catalog::pool::CommitOutcome, FilesError> {
        let generation = base + 1;
        let commit = GenerationCommit {
            file_key: key.to_owned(),
            file_ref,
            base_generation: base,
            manifest_key: format!("s3drive/chunks/manifests/{manifest}/{generation:020}.cbor"),
            manifest_sha256: SHA_HEX.to_owned(),
            size: 0,
            chunk_size: 4,
            head_etag: Some(format!("\"head-{generation}\"")),
            refs: Vec::new(),
            now_ms: 5_000,
        };
        self.catalog
            .write_immediate(|tx| commit_generation(tx, commit))
    }

    fn upload(&mut self, key: &str, file_ref: FileRef) -> Result<String, UploadError> {
        let new = NewUpload {
            file_key: key.to_owned(),
            file_ref,
            base_generation: 0,
            base_etag: None,
            chunk_size: 4,
            protection: Protection::Single,
            spool_dir: None,
        };
        self.catalog
            .write_immediate(|tx| create_upload(tx, new, 1_000))
            .map(|row| row.upload_id)
    }
}

// ---------------------------------------------------------------------------
// M5: file_ref == blake3(file_key) in every door and on read
// ---------------------------------------------------------------------------

#[test]
fn commit_generation_refuses_a_file_ref_that_is_not_blake3_of_the_key() {
    let mut f = Fixture::new("prov-commit-ref");
    let key = "s3drive/data/a";
    let forged = FileRef::parse(&fake_hex("", 'b')).unwrap();
    let error = f.commit(key, forged, 0, "r").unwrap_err();
    assert!(
        error.to_string().contains("not blake3"),
        "expected a derivation refusal, got {error}"
    );
    assert!(
        f.catalog
            .read(|conn| file_get(conn, key))
            .unwrap()
            .is_none(),
        "a refused commit wrote a row"
    );
    assert_eq!(f.catalog.pool_state().unwrap().seq, 0);

    // the honest ref passes and lands the generation
    let honest = of_key(key);
    let outcome = f.commit(key, honest.clone(), 0, "r").unwrap();
    assert_eq!(outcome.generation, 1);
    let row = f.catalog.read(|conn| file_get(conn, key)).unwrap().unwrap();
    assert_eq!(row.file_ref, honest);

    // a second commit with any other ref is still refused before the base check
    let other = FileRef::parse(&fake_hex("", 'e')).unwrap();
    let error = f.commit(key, other, 1, "r").unwrap_err();
    assert!(
        error.to_string().contains("not blake3"),
        "expected a derivation refusal, got {error}"
    );
    assert_eq!(f.catalog.pool_state().unwrap().seq, 1);

    // upper case and garbage never parse as a FileRef in the first place
    assert!(FileRef::parse(&"AB".repeat(32)).is_err());
    assert!(FileRef::parse("not-hex").is_err());
}

#[test]
fn create_upload_refuses_a_foreign_file_ref() {
    let mut f = Fixture::new("prov-upload-ref");
    let key = "s3drive/data/f";
    let forged = FileRef::parse(&fake_hex("", '9')).unwrap();
    let error = f.upload(key, forged).unwrap_err();
    assert!(
        error.to_string().contains("not blake3"),
        "expected a derivation refusal, got {error}"
    );
    let count: i64 = f
        .catalog
        .read(
            |conn| Ok(conn.query_row("SELECT COUNT(*) FROM chunk_uploads", [], |row| row.get(0))?),
        )
        .unwrap();
    assert_eq!(count, 0, "a refused upload wrote a row");

    let id = f.upload(key, of_key(key)).unwrap();
    let row = f
        .catalog
        .read(|conn| upload_get(conn, &id))
        .unwrap()
        .unwrap();
    assert_eq!(row.file_ref, of_key(key));
}

#[test]
fn tampered_file_and_upload_rows_are_refused_on_read_and_snapshot_ref() {
    let mut f = Fixture::new("prov-tampered-refs");
    let key = "s3drive/data/a";
    f.commit(key, of_key(key), 0, "r").unwrap();

    // snapshot_add_ref over a tampered file row
    f.catalog
        .write_immediate(|tx| {
            create_snapshot(
                tx,
                NewSnapshot {
                    id: "snap-1".to_owned(),
                    name: None,
                    record_key: ".s3drive/chunks/snapshots/snap-1.json".to_owned(),
                },
                1_000,
            )?;
            Ok::<_, SnapshotError>(())
        })
        .unwrap();
    let forged = fake_hex("", 'b');
    f.catalog
        .write_immediate(|tx| {
            tx.execute(
                "UPDATE chunk_files SET file_ref = ?1 WHERE file_key = ?2",
                params![forged, key],
            )?;
            Ok::<_, FederationError>(())
        })
        .unwrap();
    let error = f
        .catalog
        .write_immediate(|tx| {
            snapshot_add_ref(
                tx,
                "snap-1",
                NewSnapshotRef {
                    file_key: key.to_owned(),
                    generation: 1,
                    manifest_sha256: SHA_HEX.to_owned(),
                },
            )
        })
        .unwrap_err();
    assert!(
        error.to_string().contains("not blake3"),
        "expected a derivation refusal, got {error}"
    );
    // reads of the tampered row are CorruptRow, and a tombstone refuses too
    let read_error = f.catalog.read(|conn| file_get(conn, key)).unwrap_err();
    assert!(
        matches!(
            read_error,
            FederationError::CorruptRow {
                table: "chunk_files",
                ..
            }
        ),
        "expected CorruptRow, got {read_error}"
    );
    assert!(read_error.to_string().contains("blake3"), "{read_error}");
    let tombstone_error = f
        .catalog
        .write_immediate(|tx| {
            tombstone_file(
                tx,
                FileTombstone {
                    file_key: key.to_owned(),
                    base_generation: 1,
                    head_etag: None,
                    now_ms: 2_000,
                },
            )
        })
        .unwrap_err();
    assert!(
        matches!(
            tombstone_error,
            FilesError::Catalog(FederationError::CorruptRow {
                table: "chunk_files",
                ..
            })
        ),
        "expected CorruptRow, got {tombstone_error}"
    );

    // the same on the upload row
    let upload_key = "s3drive/data/u";
    let upload_id = f.upload(upload_key, of_key(upload_key)).unwrap();
    f.catalog
        .write_immediate(|tx| {
            tx.execute(
                "UPDATE chunk_uploads SET file_ref = ?1 WHERE upload_id = ?2",
                params![fake_hex("", 'd'), upload_id],
            )?;
            Ok::<_, FederationError>(())
        })
        .unwrap();
    let upload_error = f
        .catalog
        .read(|conn| upload_get(conn, &upload_id))
        .unwrap_err();
    assert!(
        matches!(
            upload_error,
            FederationError::CorruptRow {
                table: "chunk_uploads",
                ..
            }
        ),
        "expected CorruptRow, got {upload_error}"
    );
    assert!(
        upload_error.to_string().contains("blake3"),
        "{upload_error}"
    );
}

// ---------------------------------------------------------------------------
// M3: piece provenance derived from chunk + member + pool
// ---------------------------------------------------------------------------

#[test]
fn legitimate_raw_mirror_and_ec_pieces_pass_with_derived_provenance() {
    let mut f = Fixture::new("prov-legit");
    f.chunk(CHUNK, 1024, ChunkEncoding::Raw, 2);
    f.chunk(OTHER_CHUNK, 1001, ChunkEncoding::Ec42, 1);

    let raw = chunk_id(CHUNK);
    f.upsert(piece(&raw, 0, PieceRole::Primary, "aws")).unwrap();
    f.upsert(piece(&raw, 0, PieceRole::Replica, "gcs")).unwrap();
    let mirror = f.pieces(&raw).unwrap();
    assert_eq!(mirror.len(), 2);
    for row in &mirror {
        assert_eq!(row.physical_key, canonical_key(&raw, None));
        assert_eq!(row.key_digest, key_digest(&raw, None, &row.member_id));
        assert_eq!(row.endpoint_fingerprint, fingerprint(&row.member_id));
    }
    assert_eq!(f.indexed("aws"), 1024);
    assert_eq!(f.indexed("gcs"), 1024);

    let ec = chunk_id(OTHER_CHUNK);
    for (index, member) in MEMBERS.into_iter().cycle().take(6).enumerate() {
        // six shards across two members still land (shape, not domain, is catalog's)
        if index < 2 {
            f.upsert(piece(&ec, index as u8, PieceRole::Shard, member))
                .unwrap();
        }
    }
    let shards = f.pieces(&ec).unwrap();
    assert_eq!(shards.len(), 2);
    for row in &shards {
        assert_eq!(row.physical_key, canonical_key(&ec, Some(row.piece_index)));
        assert_eq!(
            row.key_digest,
            key_digest(&ec, Some(row.piece_index), &row.member_id)
        );
        assert_eq!(row.endpoint_fingerprint, fingerprint(&row.member_id));
    }
}

#[test]
fn piece_upsert_refuses_a_forged_physical_key_without_writing() {
    let mut f = Fixture::new("prov-forged-key");
    f.chunk(CHUNK, 1024, ChunkEncoding::Raw, 1);
    f.chunk(OTHER_CHUNK, 1001, ChunkEncoding::Ec42, 1);
    let raw = chunk_id(CHUNK);
    let ec = chunk_id(OTHER_CHUNK);

    let other_chunk_key = canonical_key(&ec, None);
    let ec_shard_for_other = canonical_key(&ec, Some(0));
    let raw_key = canonical_key(&raw, None);
    let ec_key = canonical_key(&ec, Some(0));
    let mut cases: Vec<(ChunkId, u8, PieceRole, NewPiece, &str)> = Vec::new();
    let mut raw_other = piece(&raw, 0, PieceRole::Primary, "aws");
    raw_other.physical_key = other_chunk_key;
    cases.push((
        raw.clone(),
        0,
        PieceRole::Primary,
        raw_other,
        "another chunk's key",
    ));
    let mut raw_with_shard = piece(&raw, 0, PieceRole::Primary, "aws");
    raw_with_shard.physical_key = ec_shard_for_other;
    cases.push((
        raw.clone(),
        0,
        PieceRole::Primary,
        raw_with_shard,
        "raw row with an EC shard key",
    ));
    let mut ec_with_raw = piece(&ec, 0, PieceRole::Shard, "aws");
    ec_with_raw.physical_key = raw_key.clone();
    cases.push((
        ec.clone(),
        0,
        PieceRole::Shard,
        ec_with_raw,
        "EC shard with a raw key",
    ));
    let mut ec_wrong_shard = piece(&ec, 0, PieceRole::Shard, "aws");
    ec_wrong_shard.physical_key = canonical_key(&ec, Some(1));
    cases.push((
        ec.clone(),
        0,
        PieceRole::Shard,
        ec_wrong_shard,
        "EC shard with another shard's key",
    ));
    let mut control = piece(&raw, 0, PieceRole::Primary, "aws");
    control.physical_key = format!(".s3drive/chunks/r/aa/{CHUNK}");
    cases.push((
        raw.clone(),
        0,
        PieceRole::Primary,
        control,
        "control-prefix key",
    ));
    let mut bad_dir = piece(&raw, 0, PieceRole::Primary, "aws");
    bad_dir.physical_key = format!("s3drive/chunks/r/bb/{CHUNK}");
    cases.push((
        raw.clone(),
        0,
        PieceRole::Primary,
        bad_dir,
        "wrong shard directory",
    ));

    for (id, _index, _role, piece, what) in cases {
        let error = f.upsert(piece).unwrap_err();
        let text = error.to_string();
        assert!(
            text.contains("invalid provenance") && text.contains("physical key"),
            "{what}: expected a physical-key provenance refusal, got {text}"
        );
        assert!(
            f.pieces(&id).unwrap().is_empty(),
            "{what}: a row was written"
        );
    }
    assert_eq!(f.indexed("aws"), 0);
    assert_eq!(f.indexed("gcs"), 0);
    // the honest EC key still passes afterwards
    f.upsert(piece(&ec, 0, PieceRole::Shard, "gcs")).unwrap();
    assert_eq!(f.pieces(&ec).unwrap()[0].physical_key, ec_key);
}

#[test]
fn piece_upsert_refuses_forged_key_digest_and_endpoint_fingerprint() {
    let mut f = Fixture::new("prov-forged-digests");
    f.chunk(CHUNK, 1024, ChunkEncoding::Raw, 1);
    f.chunk(OTHER_CHUNK, 1001, ChunkEncoding::Ec42, 1);
    let raw = chunk_id(CHUNK);
    let ec = chunk_id(OTHER_CHUNK);

    // key_digest cases
    let mut bad_format = piece(&raw, 0, PieceRole::Primary, "aws");
    bad_format.key_digest = "blake3:key".to_owned();
    let mut upper = piece(&raw, 0, PieceRole::Primary, "aws");
    upper.key_digest = format!("blake3:{}", "A".repeat(64));
    let mut wrong_prefix = piece(&raw, 0, PieceRole::Primary, "aws");
    wrong_prefix.key_digest = fake_hex("sha256:", 'a');
    let mut other_pool = piece(&raw, 0, PieceRole::Primary, "aws");
    other_pool.key_digest = digest_with(&prefix("aws"), "other-pool", raw.as_str(), None);
    let mut other_prefix = piece(&raw, 0, PieceRole::Primary, "aws");
    other_prefix.key_digest = digest_with(&prefix("gcs"), POOL, raw.as_str(), None);
    let mut other_chunk = piece(&raw, 0, PieceRole::Primary, "aws");
    other_chunk.key_digest = key_digest(&ec, None, "aws");
    let mut shard_tag = piece(&raw, 0, PieceRole::Primary, "aws");
    shard_tag.key_digest = key_digest(&raw, Some(0), "aws");
    let mut ec_raw_tag = piece(&ec, 0, PieceRole::Shard, "aws");
    ec_raw_tag.key_digest = key_digest(&ec, None, "aws");

    let digest_cases: Vec<(NewPiece, &str)> = vec![
        (bad_format, "short body"),
        (upper, "uppercase hex"),
        (wrong_prefix, "wrong prefix"),
        (other_pool, "another pool"),
        (other_prefix, "another member prefix"),
        (other_chunk, "another chunk"),
        (shard_tag, "raw row with the EC shard tag"),
        (ec_raw_tag, "EC row with the raw tag"),
    ];
    for (piece, what) in digest_cases {
        let id = piece.chunk_id.clone();
        let error = f.upsert(piece).unwrap_err();
        let text = error.to_string();
        assert!(
            text.contains("invalid provenance") && text.contains("key digest"),
            "{what}: expected a key-digest provenance refusal, got {text}"
        );
        assert!(
            f.pieces(&id).unwrap().is_empty(),
            "{what}: a row was written"
        );
    }

    // endpoint_fingerprint cases
    let mut bad_fp = piece(&raw, 0, PieceRole::Primary, "aws");
    bad_fp.endpoint_fingerprint = "sha256:fp".to_owned();
    let mut wrong_fp_prefix = piece(&raw, 0, PieceRole::Primary, "aws");
    wrong_fp_prefix.endpoint_fingerprint = fake_hex("blake3:", 'b');
    let mut other_member = piece(&raw, 0, PieceRole::Primary, "aws");
    other_member.endpoint_fingerprint = fingerprint("gcs");
    let mut other_endpoint = piece(&raw, 0, PieceRole::Primary, "aws");
    other_endpoint.endpoint_fingerprint =
        fingerprint_with("aws", "https://evil.example", "pool", &prefix("aws"));
    let mut other_bucket = piece(&raw, 0, PieceRole::Primary, "aws");
    other_bucket.endpoint_fingerprint =
        fingerprint_with("aws", &endpoint("aws"), "another-bucket", &prefix("aws"));
    let mut moved_prefix = piece(&raw, 0, PieceRole::Primary, "aws");
    moved_prefix.endpoint_fingerprint =
        fingerprint_with("aws", &endpoint("aws"), "pool", &prefix("gcs"));
    for (piece, what) in [
        (bad_fp, "short body"),
        (wrong_fp_prefix, "wrong prefix"),
        (other_member, "another member"),
        (other_endpoint, "another endpoint"),
        (other_bucket, "another bucket"),
        (moved_prefix, "another prefix"),
    ] {
        let error = f.upsert(piece).unwrap_err();
        let text = error.to_string();
        assert!(
            text.contains("invalid provenance") && text.contains("endpoint fingerprint"),
            "{what}: expected an endpoint-fingerprint provenance refusal, got {text}"
        );
        assert!(
            f.pieces(&raw).unwrap().is_empty(),
            "{what}: a row was written"
        );
    }
    assert_eq!(f.indexed("aws"), 0);
    assert_eq!(f.indexed("gcs"), 0);
}

#[test]
fn read_mark_and_swap_refuse_a_tampered_stored_row() {
    let mut f = Fixture::new("prov-tampered-row");
    f.chunk(CHUNK, 1024, ChunkEncoding::Raw, 2);
    let raw = chunk_id(CHUNK);
    f.upsert(piece(&raw, 0, PieceRole::Primary, "aws")).unwrap();
    assert_eq!(f.pieces(&raw).unwrap().len(), 1);

    // tamper the row with a well-formed but non-derived digest (bypasses the door)
    f.catalog
        .write_immediate(|tx| {
            tx.execute(
                "UPDATE chunk_pieces SET key_digest = ?1
                  WHERE chunk_id = ?2 AND piece_index = 0 AND member_id = 'aws'",
                params![fake_hex("blake3:", '0'), raw.as_str()],
            )?;
            Ok::<_, FederationError>(())
        })
        .unwrap();
    let read_error = f.pieces(&raw).unwrap_err();
    assert!(
        matches!(
            read_error,
            FederationError::CorruptRow {
                table: "chunk_pieces",
                ..
            }
        ),
        "expected CorruptRow on read, got {read_error}"
    );
    assert!(
        read_error.to_string().contains("invalid provenance"),
        "{read_error}"
    );

    let mark_error = f
        .catalog
        .write_immediate(|tx| {
            piece_mark_state(
                tx,
                PieceStateMark {
                    chunk_id: raw.clone(),
                    piece_index: 0,
                    member_id: "aws".to_owned(),
                    state: PieceState::Present,
                    member_etag: None,
                    member_size: None,
                    now_ms: 4_000,
                },
            )
        })
        .unwrap_err();
    assert!(
        matches!(
            mark_error,
            ChunksError::Catalog(FederationError::CorruptRow {
                table: "chunk_pieces",
                ..
            })
        ),
        "expected CorruptRow on mark_state, got {mark_error}"
    );

    let swap_error = f
        .catalog
        .write_immediate(|tx| {
            piece_swap_member(
                tx,
                PieceSwap {
                    chunk_id: raw.clone(),
                    piece_index: 0,
                    from_member: "aws".to_owned(),
                    to_member: "gcs".to_owned(),
                    physical_key: canonical_key(&raw, None),
                    key_digest: key_digest(&raw, None, "gcs"),
                    endpoint_fingerprint: fingerprint("gcs"),
                    checksum: checksum(),
                    member_etag: None,
                    member_size: None,
                    now_ms: 5_000,
                },
            )
        })
        .unwrap_err();
    assert!(
        matches!(
            swap_error,
            ChunksError::Catalog(FederationError::CorruptRow {
                table: "chunk_pieces",
                ..
            })
        ),
        "expected CorruptRow on swap, got {swap_error}"
    );

    // restore the honest row; a forged destination fingerprint is refused then
    f.catalog
        .write_immediate(|tx| {
            tx.execute(
                "UPDATE chunk_pieces SET key_digest = ?1
                  WHERE chunk_id = ?2 AND piece_index = 0 AND member_id = 'aws'",
                params![key_digest(&raw, None, "aws"), raw.as_str()],
            )?;
            Ok::<_, FederationError>(())
        })
        .unwrap();
    assert_eq!(f.pieces(&raw).unwrap().len(), 1);
    let forged_swap = PieceSwap {
        chunk_id: raw.clone(),
        piece_index: 0,
        from_member: "aws".to_owned(),
        to_member: "gcs".to_owned(),
        physical_key: canonical_key(&raw, None),
        key_digest: key_digest(&raw, None, "gcs"),
        endpoint_fingerprint: fake_hex("sha256:", 'f'),
        checksum: checksum(),
        member_etag: Some("\"e2\"".to_owned()),
        member_size: Some(1024),
        now_ms: 5_500,
    };
    let error = f
        .catalog
        .write_immediate(|tx| piece_swap_member(tx, forged_swap))
        .unwrap_err();
    assert!(
        error.to_string().contains("invalid provenance")
            && error.to_string().contains("endpoint fingerprint"),
        "expected an endpoint-fingerprint provenance refusal, got {error}"
    );
    // the failed swap wrote nothing: the source row is still on aws
    let rows = f.pieces(&raw).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].member_id, "aws");
    assert_eq!(f.indexed("aws"), 1024);
    assert_eq!(f.indexed("gcs"), 0);

    // honest swap passes and writes the destination's derived provenance
    let honest = PieceSwap {
        chunk_id: raw.clone(),
        piece_index: 0,
        from_member: "aws".to_owned(),
        to_member: "gcs".to_owned(),
        physical_key: canonical_key(&raw, None),
        key_digest: key_digest(&raw, None, "gcs"),
        endpoint_fingerprint: fingerprint("gcs"),
        checksum: checksum(),
        member_etag: Some("\"e2\"".to_owned()),
        member_size: Some(1024),
        now_ms: 6_000,
    };
    f.catalog
        .write_immediate(|tx| piece_swap_member(tx, honest))
        .unwrap();
    let rows = f.pieces(&raw).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].member_id, "gcs");
    assert_eq!(rows[0].endpoint_fingerprint, fingerprint("gcs"));
    assert_eq!(rows[0].key_digest, key_digest(&raw, None, "gcs"));
    assert_eq!(f.indexed("aws"), 0);
    assert_eq!(f.indexed("gcs"), 1024);
}

// ---------------------------------------------------------------------------
// m5: key spellings
// ---------------------------------------------------------------------------

#[test]
fn keys_refuse_traversal_backslashes_empty_segments_and_overlong_values() {
    for good in [
        "s3drive/data/f1",
        "foreign/aws/some key.bin",
        "foreign/member/dir/sub/file",
        "foreign/aws/.hidden",
        "chk1:0190f3f4-0000-7000-8000-000000000000",
    ] {
        assert!(validate_file_key(good).is_ok(), "{good:?} was refused");
    }
    let too_long = format!("a/{}", "b".repeat(1_024));
    for bad in [
        "..",
        ".",
        "../x",
        "a/../b",
        "a/./b",
        "a//b",
        "/a",
        "a/",
        "a\\b",
        "bad\nkey",
        "",
        too_long.as_str(),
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
            "{bad:?} accepted or misreported: {error}"
        );
    }
    // physical_key spellings are checked by the piece doors: a traversal or
    // control key is refused there as provenance, not taken as an address
    let mut f = Fixture::new("prov-key-spelling");
    f.chunk(CHUNK, 1024, ChunkEncoding::Raw, 1);
    let raw = chunk_id(CHUNK);
    for bad in [
        format!("s3drive/chunks/r/aa/../../{CHUNK}"),
        format!("s3drive/chunks/r/aa/{CHUNK}\\x"),
        format!("/s3drive/chunks/r/aa/{CHUNK}"),
        format!("s3drive/chunks/r/aa/{CHUNK}/"),
    ] {
        let mut piece = piece(&raw, 0, PieceRole::Primary, "aws");
        piece.physical_key = bad.clone();
        let error = f.upsert(piece).unwrap_err();
        assert!(
            error.to_string().contains("invalid provenance")
                && error.to_string().contains("physical key"),
            "{bad:?}: expected a provenance refusal, got {error}"
        );
    }
    assert!(f.pieces(&raw).unwrap().is_empty());
}
