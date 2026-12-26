//! The pin gate: `snapshot_add_ref` may only pin a generation that pinned
//! restore/verify can still keep: complete dense refs matching the generation
//! row, every chunk row ready and agreeing with its ref, every chunk carrying
//! its full expected piece set, and chunk sizes adding up to the generation
//! size. Zero-byte generations (no chunks) pin with no refs.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use rusqlite::{Connection, params};
use s3drive_catalog::pool::gc::{SweptChunk, delete_swept_chunk};
use s3drive_catalog::pool::model::{
    ChunkEncoding, ChunkId, FileRef, PieceRole, PieceState, SnapshotState,
};
use s3drive_catalog::pool::snapshots::{
    NewSnapshot, NewSnapshotRef, SnapshotError, active_snapshot_refs, create_snapshot,
    snapshot_add_ref, snapshot_get, snapshot_mark_deleting, snapshot_refs,
};
use s3drive_catalog::pool::{
    Checksum, GenerationCommit, NewChunk, NewChunkRef, NewPiece, PoolCatalog, PoolMeta,
    chunk_insert, commit_generation, generation_get, piece_delete_confirmed, piece_upsert,
    refs_of_generation,
};
use s3drive_testkit::TestDir;

const NOW: u64 = 1_700_000_000_000;
const POOL: &str = "pool";
const BUCKET: &str = "pool";

fn id(byte: char) -> ChunkId {
    ChunkId::parse(&byte.to_string().repeat(64)).unwrap()
}

fn sha(n: char) -> String {
    n.to_string().repeat(64)
}

fn checksum() -> Checksum {
    Checksum::parse("sha256:AAAA").unwrap()
}

struct Member {
    id: &'static str,
    prefix: &'static str,
    endpoint: &'static str,
}

const M1: Member = Member {
    id: "m1",
    prefix: "p1/",
    endpoint: "https://m1.example",
};
const M2: Member = Member {
    id: "m2",
    prefix: "p2/",
    endpoint: "https://m2.example",
};

struct Fixture {
    catalog: PoolCatalog,
    path: std::path::PathBuf,
    _dir: TestDir,
}

impl Fixture {
    fn new(tag: &str) -> Self {
        let dir = TestDir::new(tag);
        let path = dir.join("catalog.db");
        let catalog = PoolCatalog::open(&path, PoolMeta::new(POOL), NOW).unwrap();
        Self {
            catalog,
            path,
            _dir: dir,
        }
    }

    fn exec(&self, sql: &str, params: impl rusqlite::Params) {
        let conn = Connection::open(&self.path).unwrap();
        conn.pragma_update(None, "foreign_keys", "ON").unwrap();
        conn.execute(sql, params).unwrap();
    }

    fn member(&self, member: &Member) {
        self.exec(
            "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode, weight,
                 capacity_limit, failure_domain, health, lifecycle, health_at_ms, added_at_ms,
                 detached_at_ms)
             VALUES (?1, 's3', ?2, 'eu', ?3, ?4, 'managed', 1, NULL, ?5, 'healthy', 'attached',
                 NULL, 10, NULL)",
            params![
                member.id,
                member.endpoint,
                BUCKET,
                member.prefix,
                format!("d-{}", member.id)
            ],
        );
    }

    fn chunk(
        &mut self,
        chunk: &ChunkId,
        size: u64,
        encoding: ChunkEncoding,
        copies: u8,
        ready: bool,
    ) {
        let digests = vec![0xAB_u8; (size.div_ceil(1_048_576) as usize) * 32];
        let new = NewChunk::new(
            chunk.clone(),
            size,
            checksum(),
            encoding,
            copies,
            digests,
            NOW,
        )
        .with_ready(ready);
        self.catalog
            .write_immediate(|tx| chunk_insert(tx, new.clone()))
            .unwrap();
    }

    fn piece(&mut self, chunk: &ChunkId, index: u8, role: PieceRole, member: &Member) {
        let shard = (role == PieceRole::Shard).then_some(index);
        let piece = NewPiece {
            chunk_id: chunk.clone(),
            piece_index: index,
            role,
            member_id: member.id.to_owned(),
            physical_key: s3drive_catalog::pool::model::canonical_piece_key(chunk, shard).unwrap(),
            key_digest: s3drive_pool::piece_key_digest(member.prefix, POOL, chunk.as_str(), shard),
            endpoint_fingerprint: s3drive_pool::member_endpoint_fingerprint(
                member.id,
                member.endpoint,
                BUCKET,
                member.prefix,
            ),
            checksum: checksum(),
            member_etag: Some("\"e1\"".to_owned()),
            member_size: Some(1),
            state: PieceState::Present,
            verified_at_ms: Some(NOW),
            written_at_ms: NOW,
        };
        self.catalog
            .write_immediate(|tx| piece_upsert(tx, piece.clone()))
            .unwrap();
    }

    fn raw_chunk(&mut self, chunk: &ChunkId, size: u64, member: &Member) {
        self.chunk(chunk, size, ChunkEncoding::Raw, 1, true);
        self.piece(chunk, 0, PieceRole::Primary, member);
    }

    fn commit(
        &mut self,
        key: &str,
        generation: u64,
        base: u64,
        manifest_sha: &str,
        refs: &[(ChunkId, u64, ChunkEncoding)],
    ) {
        let total: u64 = refs.iter().map(|(_, size, _)| *size).sum();
        let file_ref = FileRef::of_key(key);
        let new_refs: Vec<NewChunkRef> = refs
            .iter()
            .enumerate()
            .map(|(index, (chunk, size, encoding))| NewChunkRef {
                chunk_index: index as u64,
                chunk_id: chunk.clone(),
                size: *size,
                checksum: checksum(),
                encoding: *encoding,
                blocks_digest: sha('3'),
            })
            .collect();
        let commit = GenerationCommit {
            file_key: key.to_owned(),
            file_ref: file_ref.clone(),
            base_generation: base,
            manifest_key: format!(
                ".s3drive/chunks/manifests/{}/{generation:020}.cbor",
                file_ref.as_str()
            ),
            manifest_sha256: manifest_sha.to_owned(),
            size: total,
            chunk_size: 4_194_304,
            head_etag: Some(format!("\"head-{generation}\"")),
            refs: new_refs,
            now_ms: NOW + generation,
        };
        self.catalog
            .write_immediate(|tx| commit_generation(tx, commit.clone()))
            .unwrap();
    }

    fn create_snapshot(&mut self, snapshot_id: &str) {
        let new = NewSnapshot {
            id: snapshot_id.to_owned(),
            name: Some(snapshot_id.to_owned()),
            record_key: format!(".s3drive/chunks/snapshots/{snapshot_id}.json"),
        };
        self.catalog
            .write_immediate(|tx| create_snapshot(tx, new.clone(), NOW))
            .unwrap();
    }

    fn try_pin(
        &mut self,
        snapshot_id: &str,
        key: &str,
        generation: u64,
        manifest_sha: &str,
    ) -> Result<s3drive_catalog::pool::SnapshotRefRow, SnapshotError> {
        let reference = NewSnapshotRef {
            file_key: key.to_owned(),
            generation,
            manifest_sha256: manifest_sha.to_owned(),
        };
        self.catalog
            .write_immediate(|tx| snapshot_add_ref(tx, snapshot_id, reference.clone()))
    }

    fn refs(&self, snapshot_id: &str) -> Vec<s3drive_catalog::pool::SnapshotRefRow> {
        self.catalog
            .read(|conn| snapshot_refs(conn, snapshot_id))
            .unwrap()
    }

    fn generation_refs(
        &self,
        key: &str,
        generation: u64,
    ) -> Vec<s3drive_catalog::pool::ChunkRefRow> {
        self.catalog
            .read(|conn| refs_of_generation(conn, key, generation))
            .unwrap()
    }

    /// What the GC sweep leaves behind once every piece of `chunk` is confirmed
    /// deleted: the chunk row goes and its dead refs are pruned in the same tx.
    fn reclaim_raw_chunk(&mut self, chunk: &ChunkId, member: &Member) {
        self.catalog
            .write_immediate(|tx| piece_delete_confirmed(tx, chunk, 0, member.id))
            .unwrap();
        let swept = self
            .catalog
            .write_immediate(|tx| delete_swept_chunk(tx, chunk))
            .unwrap();
        assert_eq!(swept, SweptChunk::Deleted);
    }
}

fn expect_incomplete(
    result: Result<s3drive_catalog::pool::SnapshotRefRow, SnapshotError>,
) -> String {
    let error = result.expect_err("pinning an incomplete generation must be refused");
    assert!(
        matches!(error, SnapshotError::GenerationIncomplete { .. }),
        "expected GenerationIncomplete, got {error:?}"
    );
    let text = error.to_string();
    assert!(
        text.contains("cannot be pinned"),
        "expected a pin refusal, got {error}"
    );
    text
}

#[test]
fn pin_after_gc_pruned_refs_is_refused_and_writes_nothing() {
    let mut f = Fixture::new("pin-pruned");
    f.member(&M1);
    let a = id('a');
    let b = id('b');
    f.raw_chunk(&a, 1000, &M1);
    f.raw_chunk(&b, 2000, &M1);
    f.commit(
        "s3drive/data/f",
        1,
        0,
        &sha('c'),
        &[(a.clone(), 1000, ChunkEncoding::Raw)],
    );
    f.commit(
        "s3drive/data/f",
        2,
        1,
        &sha('d'),
        &[(b.clone(), 2000, ChunkEncoding::Raw)],
    );

    // gen1 was swept: chunk A gone, its dead refs pruned, the generation row lives
    f.reclaim_raw_chunk(&a, &M1);
    assert!(
        f.catalog
            .read(|conn| generation_get(conn, "s3drive/data/f", 1))
            .unwrap()
            .is_some(),
        "the generation row survives the sweep"
    );
    assert!(f.generation_refs("s3drive/data/f", 1).is_empty());

    f.create_snapshot("snap-1");
    let text = expect_incomplete(f.try_pin("snap-1", "s3drive/data/f", 1, &sha('c')));
    assert!(text.contains("s3drive/data/f"), "{text}");
    assert!(text.contains('1'), "{text}");

    // nothing was written: no pin row, the snapshot is still active and empty
    assert!(f.refs("snap-1").is_empty());
    assert!(
        f.catalog
            .read(|conn| snapshot_get(conn, "snap-1"))
            .unwrap()
            .unwrap()
            .state
            == SnapshotState::Active
    );
    assert!(f.catalog.read(active_snapshot_refs).unwrap().is_empty());
    // and the live current generation is still pinnable
    f.try_pin("snap-1", "s3drive/data/f", 2, &sha('d')).unwrap();
    assert_eq!(f.refs("snap-1").len(), 1);
}

#[test]
fn pin_before_gc_succeeds_and_keeps_the_chunk_pinned_and_idempotent() {
    let mut f = Fixture::new("pin-before-gc");
    f.member(&M1);
    let a = id('a');
    let b = id('b');
    f.raw_chunk(&a, 1000, &M1);
    f.raw_chunk(&b, 2000, &M1);
    f.commit(
        "s3drive/data/f",
        1,
        0,
        &sha('c'),
        &[(a.clone(), 1000, ChunkEncoding::Raw)],
    );
    f.commit(
        "s3drive/data/f",
        2,
        1,
        &sha('d'),
        &[(b.clone(), 2000, ChunkEncoding::Raw)],
    );
    f.create_snapshot("snap-1");

    let pinned = f.try_pin("snap-1", "s3drive/data/f", 1, &sha('c')).unwrap();
    assert_eq!(pinned.generation, 1);
    // repeating the identical ref is idempotent
    assert_eq!(
        f.try_pin("snap-1", "s3drive/data/f", 1, &sha('c')).unwrap(),
        pinned
    );
    // a different generation of the same file is still a conflict
    let conflict = f
        .try_pin("snap-1", "s3drive/data/f", 2, &sha('d'))
        .unwrap_err();
    assert!(matches!(conflict, SnapshotError::RefConflict { .. }));

    // the snapshot pin keeps chunk A reachable: the sweep refuses to touch it
    f.catalog
        .write_immediate(|tx| piece_delete_confirmed(tx, &a, 0, "m1"))
        .unwrap();
    let refused = f
        .catalog
        .write_immediate(|tx| delete_swept_chunk(tx, &a))
        .unwrap();
    assert_eq!(refused, SweptChunk::Referenced);
    assert_eq!(f.generation_refs("s3drive/data/f", 1).len(), 1);
    assert!(
        f.catalog
            .read(|conn| s3drive_catalog::pool::chunk_get(conn, &a))
            .unwrap()
            .is_some()
    );
}

#[test]
fn zero_byte_generation_pins_with_zero_refs() {
    let mut f = Fixture::new("pin-zero");
    f.commit("s3drive/data/empty", 1, 0, &sha('e'), &[]);
    f.create_snapshot("snap-1");
    let pinned = f
        .try_pin("snap-1", "s3drive/data/empty", 1, &sha('e'))
        .unwrap();
    assert_eq!(pinned.generation, 1);
    // repeating is idempotent
    assert_eq!(
        f.try_pin("snap-1", "s3drive/data/empty", 1, &sha('e'))
            .unwrap(),
        pinned
    );
}

#[test]
fn a_deleting_snapshot_refuses_even_a_complete_generation() {
    let mut f = Fixture::new("pin-deleting");
    f.member(&M1);
    let a = id('a');
    f.raw_chunk(&a, 1000, &M1);
    f.commit(
        "s3drive/data/f",
        1,
        0,
        &sha('c'),
        &[(a, 1000, ChunkEncoding::Raw)],
    );
    f.create_snapshot("snap-1");
    f.catalog
        .write_immediate(|tx| snapshot_mark_deleting(tx, "snap-1"))
        .unwrap();
    let refused = f
        .try_pin("snap-1", "s3drive/data/f", 1, &sha('c'))
        .unwrap_err();
    assert!(matches!(refused, SnapshotError::SnapshotDeleting { .. }));
    assert!(f.refs("snap-1").is_empty());
}

#[test]
fn pins_of_several_files_are_checked_independently() {
    let mut f = Fixture::new("pin-several");
    f.member(&M1);
    let a = id('a');
    let b = id('b');
    let c = id('c');
    let d = id('d');
    f.raw_chunk(&a, 1000, &M1);
    f.raw_chunk(&b, 2000, &M1);
    f.raw_chunk(&c, 3000, &M1);
    f.raw_chunk(&d, 4000, &M1);
    f.commit(
        "s3drive/data/one",
        1,
        0,
        &sha('c'),
        &[(a, 1000, ChunkEncoding::Raw)],
    );
    f.commit(
        "s3drive/data/one",
        2,
        1,
        &sha('d'),
        &[(b, 2000, ChunkEncoding::Raw)],
    );
    f.commit(
        "s3drive/data/two",
        1,
        0,
        &sha('e'),
        &[(c.clone(), 3000, ChunkEncoding::Raw)],
    );
    f.commit(
        "s3drive/data/two",
        2,
        1,
        &sha('f'),
        &[(d, 4000, ChunkEncoding::Raw)],
    );
    f.reclaim_raw_chunk(&c, &M1);
    f.create_snapshot("snap-1");

    f.try_pin("snap-1", "s3drive/data/one", 1, &sha('c'))
        .unwrap();
    let text = expect_incomplete(f.try_pin("snap-1", "s3drive/data/two", 1, &sha('e')));
    assert!(text.contains("s3drive/data/two"), "{text}");
    assert_eq!(f.refs("snap-1").len(), 1, "only the accepted pin is stored");
    f.try_pin("snap-1", "s3drive/data/two", 2, &sha('f'))
        .unwrap();
    assert_eq!(f.refs("snap-1").len(), 2);
}

#[test]
fn broken_generation_shapes_are_refused() {
    // a chunk that is not ready cannot be pinned
    let mut f = Fixture::new("pin-unready");
    f.member(&M1);
    let a = id('a');
    f.chunk(&a, 1000, ChunkEncoding::Raw, 1, false);
    f.piece(&a, 0, PieceRole::Primary, &M1);
    f.commit(
        "s3drive/data/f",
        1,
        0,
        &sha('c'),
        &[(a, 1000, ChunkEncoding::Raw)],
    );
    f.create_snapshot("snap-1");
    let text = expect_incomplete(f.try_pin("snap-1", "s3drive/data/f", 1, &sha('c')));
    assert!(text.contains("not ready"), "{text}");

    // a raw chunk with no piece row
    let mut f = Fixture::new("pin-no-piece");
    f.member(&M1);
    let a = id('a');
    f.chunk(&a, 1000, ChunkEncoding::Raw, 1, true);
    f.commit(
        "s3drive/data/f",
        1,
        0,
        &sha('c'),
        &[(a, 1000, ChunkEncoding::Raw)],
    );
    f.create_snapshot("snap-1");
    let text = expect_incomplete(f.try_pin("snap-1", "s3drive/data/f", 1, &sha('c')));
    assert!(text.contains("piece"), "{text}");

    // a mirror chunk missing its replica
    let mut f = Fixture::new("pin-mirror");
    f.member(&M1);
    f.member(&M2);
    let a = id('a');
    f.chunk(&a, 1000, ChunkEncoding::Raw, 2, true);
    f.piece(&a, 0, PieceRole::Primary, &M1);
    f.commit(
        "s3drive/data/f",
        1,
        0,
        &sha('c'),
        &[(a.clone(), 1000, ChunkEncoding::Raw)],
    );
    f.create_snapshot("snap-1");
    expect_incomplete(f.try_pin("snap-1", "s3drive/data/f", 1, &sha('c')));
    f.piece(&a, 0, PieceRole::Replica, &M2);
    f.try_pin("snap-1", "s3drive/data/f", 1, &sha('c')).unwrap();

    // an ec chunk missing one shard is refused until all six are there
    let mut f = Fixture::new("pin-ec");
    f.member(&M1);
    f.member(&M2);
    let a = id('a');
    f.chunk(&a, 1000, ChunkEncoding::Ec42, 1, true);
    for shard in 0..5u8 {
        let member = if shard % 2 == 0 { &M1 } else { &M2 };
        f.piece(&a, shard, PieceRole::Shard, member);
    }
    f.commit(
        "s3drive/data/f",
        1,
        0,
        &sha('c'),
        &[(a.clone(), 1000, ChunkEncoding::Ec42)],
    );
    f.create_snapshot("snap-1");
    let text = expect_incomplete(f.try_pin("snap-1", "s3drive/data/f", 1, &sha('c')));
    assert!(text.contains("6 expected"), "{text}");
    f.piece(&a, 5, PieceRole::Shard, &M2);
    f.try_pin("snap-1", "s3drive/data/f", 1, &sha('c')).unwrap();
}

#[test]
fn hostile_refs_and_row_disagreements_are_refused() {
    // a ref that disagrees with its chunk row
    let mut f = Fixture::new("pin-ref-disagrees");
    f.member(&M1);
    let a = id('a');
    f.raw_chunk(&a, 1000, &M1);
    f.commit(
        "s3drive/data/f",
        1,
        0,
        &sha('c'),
        &[(a.clone(), 1000, ChunkEncoding::Raw)],
    );
    f.create_snapshot("snap-1");
    f.exec(
        "UPDATE chunk_refs SET size = size + 1 WHERE file_key = 's3drive/data/f' AND generation = 1",
        [],
    );
    let text = expect_incomplete(f.try_pin("snap-1", "s3drive/data/f", 1, &sha('c')));
    assert!(text.contains("disagrees"), "{text}");

    // a ref count short of chunk_count (a hole in the middle of a two-chunk gen)
    let mut f = Fixture::new("pin-ref-hole");
    f.member(&M1);
    let a = id('a');
    let b = id('b');
    f.raw_chunk(&a, 1000, &M1);
    f.raw_chunk(&b, 2000, &M1);
    f.commit(
        "s3drive/data/f",
        1,
        0,
        &sha('c'),
        &[(a, 1000, ChunkEncoding::Raw), (b, 2000, ChunkEncoding::Raw)],
    );
    f.create_snapshot("snap-1");
    f.exec(
        "DELETE FROM chunk_refs WHERE file_key = 's3drive/data/f' AND generation = 1
            AND chunk_index = 0",
        [],
    );
    let text = expect_incomplete(f.try_pin("snap-1", "s3drive/data/f", 1, &sha('c')));
    assert!(text.contains("ref"), "{text}");

    // an extra ref past chunk_count
    let mut f = Fixture::new("pin-ref-extra");
    f.member(&M1);
    let a = id('a');
    let b = id('b');
    f.raw_chunk(&a, 1000, &M1);
    f.raw_chunk(&b, 2000, &M1);
    f.commit(
        "s3drive/data/f",
        1,
        0,
        &sha('c'),
        &[(a, 1000, ChunkEncoding::Raw)],
    );
    f.create_snapshot("snap-1");
    f.exec(
        "INSERT INTO chunk_refs(file_key, generation, chunk_index, chunk_id, size, checksum,
             encoding, blocks_digest)
         VALUES ('s3drive/data/f', 1, 7, ?1, 2000, 'sha256:AAAA', 'raw', ?2)",
        params![b.as_str(), sha('3')],
    );
    expect_incomplete(f.try_pin("snap-1", "s3drive/data/f", 1, &sha('c')));

    // a raw piece whose checksum disagrees with the chunk row
    let mut f = Fixture::new("pin-piece-checksum");
    f.member(&M1);
    let a = id('a');
    f.raw_chunk(&a, 1000, &M1);
    f.commit(
        "s3drive/data/f",
        1,
        0,
        &sha('c'),
        &[(a.clone(), 1000, ChunkEncoding::Raw)],
    );
    f.create_snapshot("snap-1");
    f.exec(
        "UPDATE chunk_pieces SET checksum = 'sha256:BBBB' WHERE chunk_id = ?1",
        params![a.as_str()],
    );
    let text = expect_incomplete(f.try_pin("snap-1", "s3drive/data/f", 1, &sha('c')));
    assert!(text.contains("checksum"), "{text}");
}
