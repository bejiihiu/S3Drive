//! Chunk-model analytics against a real pool catalog on a real sqlite file.
//!
//! Every fixture row goes through the catalog's own `pool::*` writers, so the
//! numbers the analytics crate reports are the numbers the store's own statements
//! would leave behind. The two exceptions are the rows the catalog has no public
//! writer for yet: the `members` row (the store's job at pool load) and the
//! `counters_daily` traffic columns (the store's job on every call).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::PathBuf;

use rusqlite::Connection;
use s3drive_analytics::{
    ChunkDailyRow, ChunkDaySummary, ChunkGcSummary, CostModel, Day, Figure, FigureSource, Money,
    Traffic, ViewRequest, chunk_gc_candidates, chunk_generations, chunk_history,
    chunk_open_transactions, chunk_rollup, chunk_view, view,
};
use s3drive_catalog::pool::gc::mark_candidate;
use s3drive_catalog::pool::journal::{
    IntentOutcome, JournalError, NewPieceIntent, begin_piece_intent, finish_piece_intent,
};
use s3drive_catalog::pool::snapshots::{
    NewSnapshot, NewSnapshotRef, SnapshotError, create_snapshot, snapshot_add_ref,
    snapshot_mark_deleting,
};
use s3drive_catalog::pool::uploads::{NewUpload, create_upload, set_upload_state};
use s3drive_catalog::pool::{
    Checksum, ChunkEncoding, ChunkId, CommitOutcome, FederationError, FileRef, FileTombstone,
    GenerationCommit, NewChunk, NewChunkRef, NewPiece, PieceOp, PieceRole, PieceState, PoolCatalog,
    PoolMeta, Protection, UploadState, chunk_insert, commit_generation, piece_upsert,
    tombstone_file,
};
use s3drive_pool::{Cost, Currency};
use s3drive_testkit::TestDir;

const NOW: u64 = 1_798_156_800_000;
const MIB: u64 = 1_048_576;
const GIB: u64 = 1 << 30;
const MEMBERS: [&str; 6] = ["m0", "m1", "m2", "m3", "m4", "m5"];

fn hex64(tag: u8, n: u64) -> String {
    format!("{tag:02x}{n:062x}")
}

fn chunk_id(n: u64) -> ChunkId {
    ChunkId::parse(&hex64(0xaa, n)).unwrap()
}

fn checksum() -> Checksum {
    Checksum::parse("sha256:AAAA").unwrap()
}

fn blocks(n: u64) -> String {
    hex64(0xdd, n)
}

fn members_of(n: usize) -> &'static [&'static str] {
    &MEMBERS[..n]
}

struct Fixture {
    catalog: PoolCatalog,
    path: PathBuf,
    _dir: TestDir,
}

impl Fixture {
    fn bare(tag: &str) -> Self {
        let dir = TestDir::new(tag);
        let path = dir.join("catalog.db");
        let catalog = PoolCatalog::open(&path, PoolMeta::new("test-pool"), NOW).unwrap();
        Self {
            catalog,
            path,
            _dir: dir,
        }
    }

    fn new(tag: &str, member_count: usize) -> Self {
        let mut fixture = Self::bare(tag);
        for (index, id) in members_of(member_count).iter().enumerate() {
            let endpoint = format!("https://{id}.example");
            let prefix = format!("data/{id}/");
            let domain = format!("domain-{index}");
            let added = 10 + index as i64;
            let id = *id;
            fixture
                .catalog
                .write_immediate(|tx| {
                    tx.execute(
                        "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode,
                             weight, capacity_limit, failure_domain, health, lifecycle,
                             health_at_ms, added_at_ms, detached_at_ms)
                         VALUES (?1, 's3', ?2, 'eu-west-1', 'pool', ?3, 'managed', 1, NULL, ?4,
                             'healthy', 'attached', NULL, ?5, NULL)",
                        rusqlite::params![id, endpoint, prefix, domain, added],
                    )?;
                    Ok::<_, FederationError>(())
                })
                .unwrap();
        }
        fixture
    }

    /// A connection for the analytics reads (`pool analytics` reads a second
    /// handle on the same file while a mount owns the catalog).
    fn conn(&self) -> Connection {
        Connection::open(&self.path).unwrap()
    }

    fn exec(&self, sql: &str, params: impl rusqlite::Params) {
        let conn = Connection::open(&self.path).unwrap();
        conn.execute(sql, params).unwrap();
    }

    fn chunk(&mut self, id: &ChunkId, size: u64, encoding: ChunkEncoding, copies: u8) {
        let digests = vec![0xAB_u8; (size.div_ceil(MIB) * 32) as usize];
        let chunk = NewChunk::new(id.clone(), size, checksum(), encoding, copies, digests, NOW)
            .with_ready(true);
        self.catalog
            .write_immediate(|tx| chunk_insert(tx, chunk.clone()))
            .unwrap();
    }

    fn piece(&mut self, id: &ChunkId, chunk_size: u64, index: u8, role: PieceRole, member: &str) {
        let bytes = match role {
            PieceRole::Shard => u64::from(s3drive_capacity::shard_size_for(chunk_size)),
            PieceRole::Primary | PieceRole::Replica => chunk_size,
        };
        let shard = match role {
            PieceRole::Shard => Some(index),
            PieceRole::Primary | PieceRole::Replica => None,
        };
        let prefix = format!("data/{member}/");
        let piece = NewPiece {
            chunk_id: id.clone(),
            piece_index: index,
            role,
            member_id: member.to_owned(),
            physical_key: s3drive_catalog::pool::model::canonical_piece_key(id, shard).unwrap(),
            key_digest: s3drive_pool::piece_key_digest(&prefix, "test-pool", id.as_str(), shard),
            endpoint_fingerprint: s3drive_pool::member_endpoint_fingerprint(
                member,
                &format!("https://{member}.example"),
                "pool",
                &prefix,
            ),
            checksum: checksum(),
            member_etag: Some("\"etag\"".to_owned()),
            member_size: Some(bytes),
            state: PieceState::Present,
            verified_at_ms: Some(NOW),
            written_at_ms: NOW,
        };
        self.catalog
            .write_immediate(|tx| piece_upsert(tx, piece.clone()))
            .unwrap();
    }

    fn raw_chunk(&mut self, id: &ChunkId, size: u64, member: &str) {
        self.chunk(id, size, ChunkEncoding::Raw, 1);
        self.piece(id, size, 0, PieceRole::Primary, member);
    }

    fn commit(
        &mut self,
        key: &str,
        file_ref_n: u64,
        base: u64,
        manifest_n: u64,
        size: u64,
        refs: &[(&ChunkId, u64, ChunkEncoding)],
    ) -> CommitOutcome {
        let generation = base + 1;
        let refs: Vec<NewChunkRef> = refs
            .iter()
            .enumerate()
            .map(|(index, (id, chunk_size, encoding))| NewChunkRef {
                chunk_index: index as u64,
                chunk_id: (*id).clone(),
                size: *chunk_size,
                checksum: checksum(),
                encoding: *encoding,
                blocks_digest: blocks(index as u64),
            })
            .collect();
        let commit = GenerationCommit {
            file_key: key.to_owned(),
            file_ref: FileRef::of_key(key),
            base_generation: base,
            manifest_key: format!("s3drive/chunks/manifests/{file_ref_n:020}/{generation}.cbor"),
            manifest_sha256: hex64(0xc0, manifest_n),
            size,
            chunk_size: 4 * MIB,
            head_etag: None,
            refs,
            now_ms: NOW,
        };
        self.catalog
            .write_immediate(|tx| commit_generation(tx, commit.clone()))
            .unwrap()
    }

    fn tombstone(&mut self, key: &str, base: u64) {
        let tombstone = FileTombstone {
            file_key: key.to_owned(),
            base_generation: base,
            head_etag: None,
            now_ms: NOW,
        };
        self.catalog
            .write_immediate(|tx| tombstone_file(tx, tombstone))
            .unwrap();
    }

    fn snapshot_pin(&mut self, id: &str, key: &str, generation: u64, manifest_sha: &str) {
        let new = NewSnapshot {
            id: id.to_owned(),
            name: None,
            record_key: format!(".s3drive/chunks/snapshots/{id}.json"),
        };
        let reference = NewSnapshotRef {
            file_key: key.to_owned(),
            generation,
            manifest_sha256: manifest_sha.to_owned(),
        };
        self.catalog
            .write_immediate(|tx| {
                create_snapshot(tx, new.clone(), NOW)?;
                snapshot_add_ref(tx, id, reference.clone())?;
                Ok::<_, SnapshotError>(())
            })
            .unwrap();
    }

    fn snapshot_deleting(&mut self, id: &str) {
        self.catalog
            .write_immediate(|tx| snapshot_mark_deleting(tx, id))
            .unwrap();
    }

    fn open_upload(&mut self, key: &str, _file_n: u64) -> String {
        let new = NewUpload {
            file_key: key.to_owned(),
            file_ref: FileRef::of_key(key),
            base_generation: 0,
            base_etag: None,
            chunk_size: 4 * MIB,
            protection: Protection::Single,
            spool_dir: None,
        };
        self.catalog
            .write_immediate(|tx| create_upload(tx, new.clone(), NOW))
            .unwrap()
            .upload_id
    }

    fn abort_upload(&mut self, upload_id: &str) {
        self.catalog
            .write_immediate(|tx| set_upload_state(tx, upload_id, UploadState::Aborted, NOW))
            .unwrap();
    }

    fn move_intent(&mut self, id: &ChunkId, outcome: Option<IntentOutcome>) {
        let intent = NewPieceIntent::new(PieceOp::MovePiece, id.clone(), 0, 4, checksum())
            .source("m0")
            .source_physical("s3drive/chunks/a")
            .source_etag("\"e1\"")
            .destination("m1")
            .destination_physical("s3drive/chunks/b");
        self.run_intent(intent, outcome);
    }

    fn write_piece_intent(&mut self, id: &ChunkId) {
        let intent = NewPieceIntent::new(PieceOp::WritePiece, id.clone(), 0, 4, checksum())
            .destination("m1")
            .destination_physical("s3drive/chunks/c");
        self.run_intent(intent, None);
    }

    fn run_intent(&mut self, intent: NewPieceIntent, outcome: Option<IntentOutcome>) {
        self.catalog
            .write_immediate(|tx| {
                let seq = begin_piece_intent(tx, intent.clone(), NOW)?;
                match outcome {
                    Some(IntentOutcome::Committed) => {
                        finish_piece_intent(tx, seq, IntentOutcome::Applied, NOW)?;
                        finish_piece_intent(tx, seq, IntentOutcome::Committed, NOW)?;
                    }
                    Some(other) => finish_piece_intent(tx, seq, other, NOW)?,
                    None => {}
                }
                Ok::<_, JournalError>(seq)
            })
            .unwrap();
    }

    fn mark_gc(&mut self, id: &ChunkId, bytes: u64) {
        self.catalog
            .write_immediate(|tx| {
                mark_candidate(tx, id, bytes, NOW)?;
                Ok::<_, s3drive_catalog::pool::gc::GcError>(())
            })
            .unwrap();
    }

    fn set_health(&mut self, member: &str, health: &str) {
        self.catalog
            .write_immediate(|tx| {
                tx.execute(
                    "UPDATE members SET health = ?2 WHERE id = ?1",
                    rusqlite::params![member, health],
                )?;
                Ok::<_, FederationError>(())
            })
            .unwrap();
    }
}

fn slot(value: u64) -> i64 {
    i64::try_from(value).unwrap()
}

fn day(raw: &str) -> Day {
    Day::parse(raw).unwrap()
}

fn usd(storage: u64, class_a: u64, class_b: u64, egress: u64) -> Cost {
    Cost {
        storage_per_gib_month_micros: storage,
        class_a_per_1k_micros: class_a,
        class_b_per_1k_micros: class_b,
        egress_per_gib_micros: egress,
        currency: Currency::new("USD").unwrap(),
    }
}

fn usd_prices() -> CostModel {
    let price = usd(30_000, 5_000, 400, 90_000);
    let mut model = CostModel::new();
    for member in MEMBERS {
        model = model.with_price(s3drive_pool::MemberId::new(member).unwrap(), price.clone());
    }
    model
}

fn eur_prices() -> Cost {
    let mut price = usd(30_000, 5_000, 400, 90_000);
    price.currency = Currency::new("EUR").unwrap();
    price
}

// ---------------------------------------------------------------------------
// empty
// ---------------------------------------------------------------------------

#[test]
fn an_empty_catalog_reports_zeros_and_no_unknown_figures() {
    let fixture = Fixture::bare("chunk-analytics-empty");
    let conn = fixture.conn();
    let view = chunk_view(&conn, None).unwrap();
    assert_eq!(
        view,
        s3drive_analytics::ChunkAnalytics {
            logical: 0,
            unique: 0,
            physical: 0,
            data_stored: 0,
            parity_stored: 0,
            files: 0,
            chunks: 0,
            pieces: 0,
            pending_uploads: 0,
            pending_migrations: 0,
            degraded_members: 0,
            cached_locally: None,
        }
    );
    assert_eq!(
        chunk_view(&conn, Some(123)).unwrap().cached_locally,
        Some(123)
    );
    assert_eq!(chunk_generations(&conn).unwrap(), 0);
    assert_eq!(chunk_open_transactions(&conn).unwrap(), 0);
    assert_eq!(
        chunk_gc_candidates(&conn).unwrap(),
        ChunkGcSummary {
            candidates: 0,
            bytes_estimate: 0
        }
    );
    assert!(
        chunk_history(&conn, 7, NOW, &CostModel::new())
            .unwrap()
            .is_empty()
    );

    let row: ChunkDailyRow =
        chunk_rollup(&conn, day("2026-12-25"), &CostModel::new(), NOW).unwrap();
    assert_eq!(row.files, 0);
    assert_eq!(row.logical_bytes.value, 0);
    assert_eq!(row.logical_bytes.source, FigureSource::Catalog);
    assert_eq!(row.physical_bytes.value, 0);
    assert_eq!(row.physical_bytes.source, FigureSource::Indexed);
    assert_eq!(row.traffic, Traffic::ZERO);
    assert_eq!(row.cost, None, "no prices, no number");
    assert!(row.members.is_empty());
}

// ---------------------------------------------------------------------------
// the four numbers
// ---------------------------------------------------------------------------

#[test]
fn a_single_raw_file_counts_once() {
    let mut fixture = Fixture::new("chunk-analytics-single", 1);
    let id = chunk_id(1);
    fixture.raw_chunk(&id, 4096, "m0");
    fixture.commit(
        "s3drive/data/one",
        1,
        0,
        1,
        4096,
        &[(&id, 4096, ChunkEncoding::Raw)],
    );

    let conn = fixture.conn();
    let view = chunk_view(&conn, None).unwrap();
    assert_eq!(view.logical, 4096, "what the user sees");
    assert_eq!(view.unique, 4096, "one distinct chunk");
    assert_eq!(view.physical, 4096, "one raw piece on one member");
    assert_eq!(view.data_stored, 4096);
    assert_eq!(view.parity_stored, 0);
    assert_eq!(view.files, 1);
    assert_eq!(view.chunks, 1);
    assert_eq!(view.pieces, 1);
    assert_eq!(view.cached_locally, None);
    assert_eq!(
        fixture
            .catalog
            .read(|c| s3drive_catalog::pool::member_piece_bytes(c, "m0"))
            .unwrap(),
        4096,
        "physical agrees with the ledger's piece bytes"
    );
}

#[test]
fn two_files_sharing_a_chunk_are_deduplicated() {
    let mut fixture = Fixture::new("chunk-analytics-dedup", 1);
    let id = chunk_id(1);
    fixture.raw_chunk(&id, 4096, "m0");
    fixture.commit(
        "s3drive/data/a",
        1,
        0,
        1,
        4096,
        &[(&id, 4096, ChunkEncoding::Raw)],
    );
    fixture.commit(
        "s3drive/data/b",
        2,
        0,
        2,
        4096,
        &[(&id, 4096, ChunkEncoding::Raw)],
    );

    let conn = fixture.conn();
    let view = chunk_view(&conn, None).unwrap();
    assert_eq!(view.logical, 8192, "two files, two logical copies");
    assert_eq!(view.unique, 4096, "the chunk is summed once");
    assert_eq!(view.physical, 4096, "and stored once");
    assert_eq!(view.data_stored, 4096);
    assert_eq!(view.files, 2);
    assert_eq!(view.chunks, 1);
    assert_eq!(view.pieces, 1);
}

#[test]
fn mirror_two_stores_two_pieces_and_counts_physical_twice() {
    let mut fixture = Fixture::new("chunk-analytics-mirror", 2);
    let id = chunk_id(1);
    fixture.chunk(&id, 4096, ChunkEncoding::Raw, 2);
    fixture.piece(&id, 4096, 0, PieceRole::Primary, "m0");
    fixture.piece(&id, 4096, 0, PieceRole::Replica, "m1");
    fixture.commit(
        "s3drive/data/mirror",
        1,
        0,
        1,
        4096,
        &[(&id, 4096, ChunkEncoding::Raw)],
    );

    let conn = fixture.conn();
    let view = chunk_view(&conn, None).unwrap();
    assert_eq!(view.logical, 4096);
    assert_eq!(view.unique, 4096, "one distinct chunk, not two");
    assert_eq!(view.physical, 8192, "two mirror pieces");
    assert_eq!(view.data_stored, 8192);
    assert_eq!(view.parity_stored, 0);
    assert_eq!(view.chunks, 1);
    assert_eq!(view.pieces, 2);
}

#[test]
fn ec_4_2_adds_parity_and_counts_six_shards() {
    let mut fixture = Fixture::new("chunk-analytics-ec", 6);
    let id = chunk_id(1);
    fixture.chunk(&id, 4096, ChunkEncoding::Ec42, 1);
    for (index, member) in MEMBERS.iter().enumerate() {
        fixture.piece(&id, 4096, index as u8, PieceRole::Shard, member);
    }
    fixture.commit(
        "s3drive/data/ec",
        1,
        0,
        1,
        4096,
        &[(&id, 4096, ChunkEncoding::Ec42)],
    );

    let conn = fixture.conn();
    let view = chunk_view(&conn, None).unwrap();
    assert_eq!(view.logical, 4096);
    assert_eq!(view.unique, 4096, "EC shards are copies of one chunk");
    // shard = ceil(4096/4) = 1024: 4 data shards + 2 parity shards
    assert_eq!(view.data_stored, 4 * 1024);
    assert_eq!(view.parity_stored, 2 * 1024);
    assert_eq!(view.physical, 6 * 1024);
    assert_eq!(view.chunks, 1);
    assert_eq!(view.pieces, 6);
}

#[test]
fn ec_padding_rounds_the_shard_size_up_to_even() {
    let mut fixture = Fixture::new("chunk-analytics-ec-pad", 6);
    let id = chunk_id(1);
    fixture.chunk(&id, 10, ChunkEncoding::Ec42, 1);
    for (index, member) in MEMBERS.iter().enumerate() {
        fixture.piece(&id, 10, index as u8, PieceRole::Shard, member);
    }
    fixture.commit(
        "s3drive/data/pad",
        1,
        0,
        1,
        10,
        &[(&id, 10, ChunkEncoding::Ec42)],
    );

    let conn = fixture.conn();
    let view = chunk_view(&conn, None).unwrap();
    assert_eq!(view.unique, 10);
    // ceil(10/4) = 3, rounded up to an even shard = 4, so 4*4 data + 2*4 parity
    assert_eq!(view.data_stored, 16);
    assert_eq!(view.parity_stored, 8);
    assert_eq!(view.physical, 24);
    assert_eq!(view.pieces, 6);
}

// ---------------------------------------------------------------------------
// tombstones and snapshots
// ---------------------------------------------------------------------------

#[test]
fn a_tombstoned_file_stops_counting_until_an_active_snapshot_pins_it() {
    let mut fixture = Fixture::new("chunk-analytics-tombstone", 1);
    let id = chunk_id(1);
    fixture.raw_chunk(&id, 4096, "m0");
    fixture.commit(
        "s3drive/data/gone",
        1,
        0,
        1,
        4096,
        &[(&id, 4096, ChunkEncoding::Raw)],
    );
    fixture.tombstone("s3drive/data/gone", 1);

    let conn = fixture.conn();
    let gone = chunk_view(&conn, None).unwrap();
    assert_eq!(gone.files, 0, "a tombstone is not a live file");
    assert_eq!(gone.logical, 0);
    assert_eq!(gone.chunks, 0);
    assert_eq!(gone.unique, 0);
    assert_eq!(gone.physical, 0, "unreachable bytes are GC's business");
    assert_eq!(gone.pieces, 0, "pieces counted with their reachable chunks");

    // an active snapshot pins generation 1's chunk back into the reachable set
    fixture.snapshot_pin("snap-1", "s3drive/data/gone", 1, &hex64(0xc0, 1));
    let pinned = chunk_view(&conn, None).unwrap();
    assert_eq!(pinned.files, 0, "the file is still deleted");
    assert_eq!(pinned.logical, 0);
    assert_eq!(pinned.chunks, 1, "the snapshot keeps its chunk alive");
    assert_eq!(pinned.unique, 4096);
    assert_eq!(pinned.physical, 4096);
    assert_eq!(pinned.pieces, 1);
}

#[test]
fn an_active_snapshot_counts_old_generations_and_deleting_ones_do_not() {
    let mut fixture = Fixture::new("chunk-analytics-snapshot", 1);
    let old = chunk_id(1);
    let new = chunk_id(2);
    fixture.raw_chunk(&old, 4096, "m0");
    fixture.raw_chunk(&new, 8192, "m0");
    fixture.commit(
        "s3drive/data/v",
        1,
        0,
        11,
        4096,
        &[(&old, 4096, ChunkEncoding::Raw)],
    );
    fixture.commit(
        "s3drive/data/v",
        1,
        1,
        12,
        8192,
        &[(&new, 8192, ChunkEncoding::Raw)],
    );

    let conn = fixture.conn();
    let live = chunk_view(&conn, None).unwrap();
    assert_eq!(live.files, 1);
    assert_eq!(live.logical, 8192);
    assert_eq!(live.chunks, 1, "only the current generation is live");
    assert_eq!(live.unique, 8192);
    assert_eq!(live.physical, 8192);
    assert_eq!(live.pieces, 1);

    fixture.snapshot_pin("snap-1", "s3drive/data/v", 1, &hex64(0xc0, 11));
    let pinned = chunk_view(&conn, None).unwrap();
    assert_eq!(
        pinned.logical, 8192,
        "logical still counts the live file once"
    );
    assert_eq!(pinned.files, 1);
    assert_eq!(pinned.chunks, 2, "both generations' chunks are reachable");
    assert_eq!(pinned.unique, 4096 + 8192);
    assert_eq!(pinned.physical, 4096 + 8192);
    assert_eq!(pinned.pieces, 2);

    fixture.snapshot_deleting("snap-1");
    let deleting = chunk_view(&conn, None).unwrap();
    assert_eq!(deleting.chunks, 1, "a deleting snapshot pins nothing");
    assert_eq!(deleting.unique, 8192);
    assert_eq!(deleting.physical, 8192);
    assert_eq!(deleting.pieces, 1);
}

#[test]
fn a_zero_byte_live_file_is_one_file_with_no_chunks() {
    let mut fixture = Fixture::new("chunk-analytics-zero", 1);
    fixture.commit("s3drive/data/empty", 1, 0, 1, 0, &[]);

    let conn = fixture.conn();
    let view = chunk_view(&conn, None).unwrap();
    assert_eq!(view.files, 1, "a zero-byte file is still a file");
    assert_eq!(view.logical, 0);
    assert_eq!(view.chunks, 0);
    assert_eq!(view.unique, 0);
    assert_eq!(view.physical, 0);
    assert_eq!(view.pieces, 0);
}

// ---------------------------------------------------------------------------
// pending work, health, helpers
// ---------------------------------------------------------------------------

#[test]
fn pending_work_comes_from_its_own_chunk_tables() {
    let mut fixture = Fixture::new("chunk-analytics-pending", 6);
    let id = chunk_id(1);
    fixture.raw_chunk(&id, 4096, "m0");
    fixture.commit(
        "s3drive/data/one",
        1,
        0,
        1,
        4096,
        &[(&id, 4096, ChunkEncoding::Raw)],
    );

    let open = fixture.open_upload("s3drive/data/uploading", 2);
    let aborted = fixture.open_upload("s3drive/data/aborted", 3);
    fixture.abort_upload(&aborted);
    assert!(open.starts_with("chk1:"));

    // one open move, one committed move, and a write intent that is not a move
    fixture.move_intent(&id, None);
    fixture.move_intent(&id, Some(IntentOutcome::Committed));
    fixture.write_piece_intent(&id);

    fixture.set_health("m0", "degraded");
    fixture.set_health("m5", "offline");

    fixture.exec(
        "INSERT INTO chunk_transactions(id, kind, file_key, file_ref, base_generation,
             new_generation, state, chunk_size, size, created_at_ms, touched_at_ms)
         VALUES ('t1', 'put', 's3drive/data/t1', ?1, 0, 1, 'upload', 4, 4, ?2, ?2)",
        rusqlite::params![hex64(0xbb, 50), slot(NOW)],
    );
    fixture.exec(
        "INSERT INTO chunk_transactions(id, kind, file_key, file_ref, base_generation,
             new_generation, state, chunk_size, size, created_at_ms, touched_at_ms)
         VALUES ('t2', 'put', 's3drive/data/t2', ?1, 0, 1, 'complete', 4, 4, ?2, ?2)",
        rusqlite::params![hex64(0xbb, 51), slot(NOW)],
    );
    fixture.mark_gc(&id, 4096);

    let conn = fixture.conn();
    let view = chunk_view(&conn, None).unwrap();
    assert_eq!(view.pending_uploads, 1, "only the open upload");
    assert_eq!(view.pending_migrations, 1, "only the open move intent");
    assert_eq!(view.degraded_members, 2, "everything but healthy");
    assert_eq!(chunk_generations(&conn).unwrap(), 1);
    assert_eq!(chunk_open_transactions(&conn).unwrap(), 1);
    assert_eq!(
        chunk_gc_candidates(&conn).unwrap(),
        ChunkGcSummary {
            candidates: 1,
            bytes_estimate: 4096
        }
    );
}

// ---------------------------------------------------------------------------
// day traffic, cost, rollup
// ---------------------------------------------------------------------------

#[test]
fn day_traffic_and_cost_come_from_the_files_counters() {
    let fixture = Fixture::new("chunk-analytics-days", 2);
    let today = day("2026-12-25");
    let yesterday = day("2026-12-24");
    // `objects` is the v2 whole-object counter; chunk history must read `files`
    fixture.exec(
        "INSERT INTO counters_daily(day, member_id, puts, gets, deletes, bytes_written,
             bytes_read, logical_bytes, objects, files, physical_sampled)
         VALUES (?1, 'm0', 1000, 0, 1, 100, 0, ?2, 777, 2, ?3)",
        rusqlite::params![today.to_string(), slot(4 * GIB), slot(GIB)],
    );
    fixture.exec(
        "INSERT INTO counters_daily(day, member_id, puts, gets, deletes, bytes_written,
             bytes_read, logical_bytes, objects, files, physical_sampled)
         VALUES (?1, 'm1', 0, 2000, 2, 0, ?2, ?3, 888, 1, ?4)",
        rusqlite::params![today.to_string(), slot(GIB), slot(8 * GIB), slot(2 * GIB),],
    );
    fixture.exec(
        "INSERT INTO counters_daily(day, member_id, puts, gets, deletes, bytes_written,
             bytes_read, logical_bytes, objects, files, physical_sampled)
         VALUES (?1, 'm0', 9, 9, 9, 9, 9, 0, 0, 9, 0)",
        rusqlite::params![yesterday.to_string()],
    );

    let conn = fixture.conn();
    let costs = usd_prices();
    let days = chunk_history(&conn, 1, NOW, &costs).unwrap();
    assert_eq!(days.len(), 1, "yesterday is outside the window");
    let summary: &ChunkDaySummary = &days[0];
    assert_eq!(summary.day, today);
    assert_eq!(summary.files, 3, "row.files summed, row.objects ignored");
    assert_eq!(summary.logical_bytes.value, 12 * GIB);
    assert_eq!(summary.logical_bytes.source, FigureSource::Catalog);
    assert_eq!(summary.logical_bytes.at_ms, today.start_ms());
    assert_eq!(summary.physical_sampled.value, 3 * GIB);
    assert_eq!(summary.physical_sampled.source, FigureSource::Indexed);
    assert_eq!(summary.traffic.puts, 1000);
    assert_eq!(summary.traffic.gets, 2000);
    assert_eq!(summary.traffic.deletes, 3);
    assert_eq!(summary.traffic.bytes_written, 100);
    assert_eq!(summary.traffic.bytes_read, GIB);
    // m0: 1 GiB storage (30000)

    // /30 = 1000 + 1000 puts * 5000/1000 = 5000; m1: 2 GiB storage = 2000 +
    // 2000 gets * 400/1000 = 800 + 1 GiB egress = 90000; total = 98800
    assert_eq!(summary.cost.as_ref().unwrap().micros, 98_800);
    assert_eq!(summary.cost.as_ref().unwrap().currency.as_str(), "USD");

    let both = chunk_history(&conn, 2, NOW, &costs).unwrap();
    assert_eq!(both.len(), 2, "oldest first");
    assert_eq!(both[0].day, yesterday);
    assert_eq!(both[0].files, 9);
    assert_eq!(both[1].day, today);
}

#[test]
fn chunk_rollup_samples_the_chunk_tables_and_keeps_the_stores_traffic() {
    let mut fixture = Fixture::new("chunk-analytics-rollup", 6);
    let a = chunk_id(1);
    let b = chunk_id(2);
    fixture.raw_chunk(&a, 4096, "m0");
    fixture.raw_chunk(&b, 4096, "m1");
    // f1 holds both chunks (m0 has a, m1 has b); f2 shares b (m1)
    fixture.commit(
        "s3drive/data/f1",
        1,
        0,
        1,
        8192,
        &[
            (&a, 4096, ChunkEncoding::Raw),
            (&b, 4096, ChunkEncoding::Raw),
        ],
    );
    fixture.commit(
        "s3drive/data/f2",
        2,
        0,
        2,
        4096,
        &[(&b, 4096, ChunkEncoding::Raw)],
    );

    let today = day("2026-12-25");
    fixture.exec(
        "INSERT INTO counters_daily(day, member_id, puts, gets, deletes, bytes_written,
             bytes_read, objects)
         VALUES (?1, 'm0', 2, 1, 0, 10, 20, 42)",
        rusqlite::params![today.to_string()],
    );

    let conn = fixture.conn();
    let costs = usd_prices();
    let row = chunk_rollup(&conn, today, &costs, NOW).unwrap();
    assert_eq!(row.files, 2, "two live files in the pool");
    assert_eq!(row.logical_bytes.value, 12_288);
    assert_eq!(row.physical_bytes.value, 8192);
    assert_eq!(row.traffic.puts, 2);
    assert_eq!(row.traffic.gets, 1);
    assert_eq!(row.members.len(), 6, "every member row, zero or not");

    let m0 = row.members.iter().find(|m| m.member == "m0").unwrap();
    assert_eq!(m0.files, 1, "m0 holds bytes of f1 only");
    assert_eq!(m0.logical_bytes.value, 8192);
    assert_eq!(m0.physical_bytes.value, 4096);
    assert_eq!(m0.traffic.puts, 2);
    assert_eq!(
        m0.cost.as_ref().unwrap().micros,
        10,
        "2 puts * 5000/1000; storage bytes floor to zero micros"
    );

    let m1 = row.members.iter().find(|m| m.member == "m1").unwrap();
    assert_eq!(m1.files, 2, "m1 holds b, shared by f1 and f2");
    assert_eq!(m1.logical_bytes.value, 12_288);
    assert_eq!(m1.physical_bytes.value, 4096);
    assert_eq!(m1.traffic, Traffic::ZERO);
    assert_eq!(m1.cost.as_ref().unwrap().micros, 0);
    assert_eq!(row.cost.as_ref().unwrap().micros, 10);

    // only the three sample columns moved; traffic and the v2 objects column stayed
    let stored: (i64, i64, i64, i64, i64, i64) = conn
        .query_row(
            "SELECT files, logical_bytes, physical_sampled, objects, puts, gets
               FROM counters_daily WHERE day = ?1 AND member_id = 'm0'",
            rusqlite::params![today.to_string()],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(
        stored,
        (1, 8192, 4096, 42, 2, 1),
        "chunk rollup writes files and keeps objects/puts/gets intact"
    );

    // and history reads that sample back per member, summing across members
    let days = chunk_history(&conn, 1, NOW, &costs).unwrap();
    assert_eq!(days[0].files, 3, "m0=1 + m1=2");
    assert_eq!(days[0].logical_bytes.value, 8192 + 12_288);
    assert_eq!(days[0].physical_sampled.value, 4096 + 4096);
    assert_eq!(days[0].traffic.puts, 2);
    assert_eq!(days[0].cost.as_ref().unwrap().micros, 10);
}

#[test]
fn a_member_without_a_price_has_no_cost_and_the_pool_has_no_total() {
    let mut fixture = Fixture::new("chunk-analytics-unpriced", 6);
    let id = chunk_id(1);
    fixture.raw_chunk(&id, 4096, "m0");
    fixture.commit(
        "s3drive/data/one",
        1,
        0,
        1,
        4096,
        &[(&id, 4096, ChunkEncoding::Raw)],
    );

    let costs = CostModel::new()
        .with_price(
            s3drive_pool::MemberId::new("m0").unwrap(),
            usd(30_000, 5_000, 400, 90_000),
        )
        .with_price(
            s3drive_pool::MemberId::new("m1").unwrap(),
            usd(30_000, 5_000, 400, 90_000),
        );

    let conn = fixture.conn();
    let row = chunk_rollup(&conn, day("2026-12-25"), &costs, NOW).unwrap();
    assert!(row.members[0].cost.is_some());
    assert!(row.members[1].cost.is_some());
    assert_eq!(
        row.members[2].cost, None,
        "an unpriced member is unknown, not free"
    );
    assert_eq!(
        row.cost, None,
        "a partial sum is not a pool total, so there is no pool total"
    );
}

#[test]
fn a_pool_of_mixed_currencies_refuses_a_chunk_cost_total() {
    let mut fixture = Fixture::new("chunk-analytics-currencies", 2);
    let id = chunk_id(1);
    fixture.raw_chunk(&id, 4096, "m0");
    fixture.commit(
        "s3drive/data/one",
        1,
        0,
        1,
        4096,
        &[(&id, 4096, ChunkEncoding::Raw)],
    );
    let costs = CostModel::new()
        .with_price(
            s3drive_pool::MemberId::new("m0").unwrap(),
            usd(30_000, 5_000, 400, 90_000),
        )
        .with_price(s3drive_pool::MemberId::new("m1").unwrap(), eur_prices());

    let conn = fixture.conn();
    let today = day("2026-12-25");
    let refused = chunk_rollup(&conn, today, &costs, NOW).unwrap_err();
    assert!(
        matches!(
            refused,
            s3drive_analytics::AnalyticsError::MixedCurrencies { .. }
        ),
        "{refused}"
    );
    // a refused rollup wrote nothing at all
    let stored: i64 = conn
        .query_row("SELECT COUNT(*) FROM counters_daily", [], |r| r.get(0))
        .unwrap();
    assert_eq!(stored, 0, "no half-sample behind");
}

// ---------------------------------------------------------------------------
// absurd numbers, separation from the object view
// ---------------------------------------------------------------------------

#[test]
fn absurd_sizes_saturate_instead_of_wrapping() {
    let mut fixture = Fixture::new("chunk-analytics-huge", 3);
    let huge = i64::MAX as u64;
    fixture.commit("s3drive/data/h1", 1, 0, 1, huge, &[]);
    fixture.commit("s3drive/data/h2", 2, 0, 2, huge, &[]);
    fixture.commit("s3drive/data/h3", 3, 0, 3, huge, &[]);

    let conn = fixture.conn();
    let view = chunk_view(&conn, None).unwrap();
    assert_eq!(view.files, 3);
    assert_eq!(
        view.logical,
        u64::MAX,
        "three i64::MAX files saturate instead of wrapping"
    );
    assert_eq!(view.chunks, 0);

    let today = day("2026-12-25");
    for member in ["m0", "m1", "m2"] {
        fixture.exec(
            "INSERT INTO counters_daily(day, member_id, puts, gets, deletes, bytes_written,
                 bytes_read, files)
             VALUES (?1, ?2, ?3, ?3, ?3, 0, 0, ?3)",
            rusqlite::params![today.to_string(), member, slot(i64::MAX as u64)],
        );
    }
    let days = chunk_history(&conn, 1, NOW, &CostModel::new()).unwrap();
    assert_eq!(days[0].traffic.puts, u64::MAX);
    assert_eq!(days[0].traffic.gets, u64::MAX);
    assert_eq!(days[0].traffic.deletes, u64::MAX);
    assert_eq!(days[0].files, u64::MAX);
    let money = Money::new(i64::MAX, Currency::new("USD").unwrap());
    assert_eq!(money.clone().checked_add(money).unwrap().micros, i64::MAX);
}

#[test]
fn a_chunk_sample_the_column_cannot_hold_is_refused_rather_than_clamped() {
    let mut fixture = Fixture::new("chunk-analytics-sample-too-big", 2);
    let id = chunk_id(1);
    fixture.raw_chunk(&id, 4096, "m0");
    let huge = i64::MAX as u64;
    // two live files this large both reference the chunk on m0: the per-member
    // logical sample is past what a signed 64-bit column can store
    fixture.commit(
        "s3drive/data/huge-1",
        1,
        0,
        1,
        huge,
        &[(&id, 4096, ChunkEncoding::Raw)],
    );
    fixture.commit(
        "s3drive/data/huge-2",
        2,
        0,
        2,
        huge,
        &[(&id, 4096, ChunkEncoding::Raw)],
    );

    let conn = fixture.conn();
    let refused = chunk_rollup(&conn, day("2026-12-25"), &CostModel::new(), NOW).unwrap_err();
    match refused {
        s3drive_analytics::AnalyticsError::ValueTooLarge { column, value, .. } => {
            assert_eq!(column, "logical_bytes");
            assert!(value > i64::MAX as u64);
        }
        other => panic!("expected the stored-sample refusal, got {other}"),
    }
    let stored: i64 = conn
        .query_row("SELECT COUNT(*) FROM counters_daily", [], |r| r.get(0))
        .unwrap();
    assert_eq!(stored, 0, "a refused rollup leaves no half-sample behind");
}

#[test]
fn the_old_object_view_does_not_see_chunk_rows() {
    let mut fixture = Fixture::new("chunk-analytics-old-separate", 1);
    let id = chunk_id(1);
    fixture.raw_chunk(&id, 4096, "m0");
    fixture.commit(
        "s3drive/data/one",
        1,
        0,
        1,
        4096,
        &[(&id, 4096, ChunkEncoding::Raw)],
    );

    let conn = fixture.conn();
    let old = view(&conn, ViewRequest::new(1, NOW, &CostModel::new())).unwrap();
    assert_eq!(
        old.objects, 0,
        "old object queries stay on objects/locations"
    );
    assert_eq!(old.logical.value, 0);
    assert_eq!(old.physical_indexed.value, 0);

    let chunk = chunk_view(&conn, None).unwrap();
    assert_eq!(chunk.files, 1);
    assert_eq!(chunk.logical, 4096);
    assert_eq!(chunk.physical, 4096);

    // the figure type still labels them differently
    assert_eq!(
        Figure::catalog(chunk.logical, NOW).source,
        FigureSource::Catalog
    );
    assert_eq!(
        Figure::indexed(chunk.physical, NOW).source,
        FigureSource::Indexed
    );
}
