//! T21: the crash recovery matrix over the in-memory fake member buckets and a
//! real in-memory pool catalog.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::sync::Arc;

use s3drive_catalog::pool::TxnState as CatalogTxnState;
use s3drive_catalog::pool::journal::{NewPieceIntent, piece_intent_at};
use s3drive_catalog::pool::model::{
    Checksum as CatalogChecksum, ChunkId as CatalogChunkId, PieceIntentState, PieceOp, PieceRole,
    PieceState, TxnKind as CatalogTxnKind,
};
use s3drive_catalog::pool::{
    ChunkEncoding as CatalogEncoding, FileRef as CatalogFileRef, FileTombstone, GenerationCommit,
    NewChunk, NewPiece, PoolCatalog, PoolMeta, chunk_get, chunk_insert, file_get, generation_get,
    piece_upsert, pieces_of_chunk, refs_of_generation, tombstone_file,
};
use s3drive_core::{Checksum, ChecksumAlgorithm};
use s3drive_manifest::{
    BLOCK_SIZE, ChunkEncoding, ChunkId, Digest32, FileRef, HEAD_FORMAT_VERSION, HeadRecord,
    Manifest, ManifestChunk, blocks_digest_anchor,
};
use s3drive_transaction::{
    ControlError, FILE_COMMIT_PAYLOAD_FORMAT, FILE_DELETE_PAYLOAD_FORMAT, FileCommitPayload,
    FileDeletePayload, IntentRecoveryOutcome, JournalKind, RecoveryOptions, TXN_FORMAT_VERSION,
    TxnComplete, TxnError, TxnKind, TxnRecord, TxnRecoveryOutcome, TxnStart, TxnState, advance_txn,
    begin_txn, commit_transaction, mark_txn_commit_in, recover, txn_get,
};
use support::{EPOCH, FakeBucket, mac_key, sha256_hex};
use tokio_util::sync::CancellationToken;

const NOW: u64 = 1_700_000_000_000;
const STALE_BEFORE: u64 = NOW - 60_000;
const CHUNK_SIZE: u64 = 4 << 20;
const KEY: &str = "s3drive/data/file.bin";
const CONTENT: &[u8] = b"recovery bytes";

fn token() -> CancellationToken {
    CancellationToken::new()
}

fn chunk_hex(tag: char) -> String {
    let nibble = char::from_digit(((tag as u32) % 15) + 1, 16).unwrap();
    std::iter::repeat_n(nibble, 64).collect()
}

/// The canonical physical key of a raw chunk: `s3drive/chunks/r/<2>/<hex>`.
fn raw_key(chunk: &CatalogChunkId) -> String {
    let hex = chunk.as_str();
    format!("s3drive/chunks/r/{}/{}", &hex[..2], hex)
}

fn checksum_of(content: &[u8]) -> (CatalogChecksum, [u8; 32]) {
    use sha2::{Digest as _, Sha256};
    let digest: [u8; 32] = Sha256::digest(content).into();
    let core = Checksum::from_digest(ChecksumAlgorithm::Sha256, &digest).unwrap();
    (CatalogChecksum::from_core(&core), digest)
}

struct World {
    bucket: Arc<FakeBucket>,
    plane: s3drive_transaction::ChunkControlPlane,
    catalog: PoolCatalog,
    m1: Arc<FakeBucket>,
    m2: Arc<FakeBucket>,
}

impl World {
    fn new() -> Self {
        let bucket = FakeBucket::new();
        let plane = s3drive_transaction::ChunkControlPlane::new(
            bucket.clone(),
            ".s3drive",
            EPOCH,
            mac_key(),
        )
        .unwrap();
        let mut catalog = PoolCatalog::open_in_memory(PoolMeta::new("recovery-pool"), NOW).unwrap();
        for member in ["m1", "m2", "m3"] {
            catalog
                .write_immediate(|tx| -> Result<(), TxnError> {
                    tx.execute(
                        "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode,
                                weight, capacity_limit, failure_domain, health, lifecycle,
                                health_at_ms, added_at_ms, detached_at_ms)
                         VALUES (?1,'fake',?2,'us',?3,'','managed',1,NULL,?4,'healthy','active',
                                 NULL,?5,NULL)",
                        rusqlite::params![
                            member,
                            format!("http://{member}"),
                            format!("b-{member}"),
                            format!("d-{member}"),
                            NOW as i64,
                        ],
                    )?;
                    Ok(())
                })
                .unwrap();
        }
        Self {
            bucket,
            plane,
            catalog,
            m1: FakeBucket::new(),
            m2: FakeBucket::new(),
        }
    }

    fn opts(&self) -> RecoveryOptions {
        RecoveryOptions::new(NOW)
            .with_stale_before(STALE_BEFORE)
            .with_member("m1", self.m1.clone())
            .with_member("m2", self.m2.clone())
    }

    fn insert_chunk(
        &mut self,
        tag: char,
        content: &[u8],
        ready: bool,
    ) -> (CatalogChunkId, CatalogChecksum) {
        let (checksum, digest) = checksum_of(content);
        let id = CatalogChunkId::parse(&chunk_hex(tag)).unwrap();
        let new = NewChunk::new(
            id.clone(),
            content.len() as u64,
            checksum.clone(),
            CatalogEncoding::Raw,
            1,
            digest.to_vec(),
            NOW,
        )
        .with_ready(ready);
        self.catalog
            .write_immediate(|tx| -> Result<(), TxnError> {
                chunk_insert(tx, new)?;
                Ok(())
            })
            .unwrap();
        (id, checksum)
    }

    fn insert_piece(
        &mut self,
        chunk: &CatalogChunkId,
        checksum: &CatalogChecksum,
        member: &str,
        physical: &str,
        etag: Option<&str>,
        size: u64,
    ) {
        let piece = NewPiece {
            chunk_id: chunk.clone(),
            piece_index: 0,
            role: PieceRole::Primary,
            member_id: member.to_owned(),
            physical_key: physical.to_owned(),
            key_digest: s3drive_pool::piece_key_digest("", "recovery-pool", chunk.as_str(), None),
            endpoint_fingerprint: s3drive_pool::member_endpoint_fingerprint(
                member,
                &format!("http://{member}"),
                &format!("b-{member}"),
                "",
            ),
            checksum: checksum.clone(),
            member_etag: etag.map(str::to_owned),
            member_size: Some(size),
            state: PieceState::Present,
            verified_at_ms: Some(NOW),
            written_at_ms: NOW,
        };
        self.catalog
            .write_immediate(|tx| -> Result<(), TxnError> {
                piece_upsert(tx, piece)?;
                Ok(())
            })
            .unwrap();
    }

    fn begin_intent(&mut self, intent: NewPieceIntent, reserve_member: Option<&str>) -> u64 {
        let bytes = intent.bytes;
        let chunk = intent.chunk_id.as_str().to_owned();
        let piece_index = intent.piece_index;
        let seq = self
            .catalog
            .write_immediate(|tx| -> Result<u64, TxnError> {
                let seq = s3drive_catalog::pool::journal::begin_piece_intent(tx, intent, NOW)?;
                Ok(seq)
            })
            .unwrap();
        if let Some(member) = reserve_member {
            self.catalog
                .write_immediate(|tx| -> Result<(), TxnError> {
                    tx.execute(
                        "INSERT INTO reservations(id, member_id, object_key, chunk_id, piece_index,
                                seq, bytes, created_at_ms, touched_at_ms)
                         VALUES (?1, ?2, '', ?3, ?4, NULL, ?5, ?6, ?6)",
                        rusqlite::params![
                            format!("res-{seq}"),
                            member,
                            chunk,
                            i64::from(piece_index),
                            bytes as i64,
                            NOW as i64,
                        ],
                    )?;
                    Ok(())
                })
                .unwrap();
        }
        seq
    }

    fn age_intent(&mut self, seq: u64, touched_at_ms: u64) {
        self.catalog
            .write_immediate(|tx| -> Result<(), TxnError> {
                tx.execute(
                    "UPDATE piece_journal SET touched_at_ms = ?2 WHERE seq = ?1",
                    rusqlite::params![seq as i64, touched_at_ms as i64],
                )?;
                Ok(())
            })
            .unwrap();
    }

    fn intent(&self, seq: u64) -> s3drive_catalog::pool::model::PieceIntentRow {
        self.catalog
            .read_with(|conn| piece_intent_at(conn, seq))
            .unwrap()
            .unwrap()
    }

    fn reservations(&self) -> i64 {
        self.catalog
            .read_with(|conn| {
                Ok::<_, TxnError>(conn.query_row(
                    "SELECT COUNT(*) FROM reservations",
                    [],
                    |row| row.get(0),
                )?)
            })
            .unwrap()
    }
}

fn write_intent(
    chunk: &CatalogChunkId,
    checksum: &CatalogChecksum,
    bytes: u64,
    member: &str,
    physical: &str,
) -> NewPieceIntent {
    NewPieceIntent::new(
        PieceOp::WritePiece,
        chunk.clone(),
        0,
        bytes,
        checksum.clone(),
    )
    .destination(member)
    .destination_physical(physical)
}

#[allow(clippy::too_many_arguments)]
fn move_intent(
    chunk: &CatalogChunkId,
    checksum: &CatalogChecksum,
    bytes: u64,
    src_member: &str,
    src_physical: &str,
    src_etag: &str,
    dst_member: &str,
    dst_physical: &str,
) -> NewPieceIntent {
    NewPieceIntent::new(
        PieceOp::MovePiece,
        chunk.clone(),
        0,
        bytes,
        checksum.clone(),
    )
    .source(src_member)
    .source_physical(src_physical)
    .source_etag(src_etag)
    .destination(dst_member)
    .destination_physical(dst_physical)
}

fn delete_intent(
    chunk: &CatalogChunkId,
    checksum: &CatalogChecksum,
    bytes: u64,
    member: &str,
    physical: &str,
    etag: &str,
) -> NewPieceIntent {
    NewPieceIntent::new(
        PieceOp::DeletePiece,
        chunk.clone(),
        0,
        bytes,
        checksum.clone(),
    )
    .source(member)
    .source_physical(physical)
    .source_etag(etag)
}

fn manifest_with_chunk(
    tag: char,
    content: &[u8],
    generation: u64,
    parent: Option<u64>,
) -> (Vec<u8>, String) {
    use sha2::{Digest as _, Sha256};
    let digest: [u8; 32] = Sha256::digest(content).into();
    let chunk = ManifestChunk {
        index: 0,
        id: ChunkId::parse(&chunk_hex(tag)).unwrap(),
        size: content.len() as u32,
        checksum: Digest32::sha256(digest),
        encoding: ChunkEncoding::Raw,
        blocks_digest: blocks_digest_anchor(&[digest]),
    };
    let manifest = Manifest {
        format: 1,
        file_ref: FileRef::of_key(KEY),
        generation,
        parent_generation: parent,
        size: content.len() as u64,
        chunk_size: CHUNK_SIZE,
        block_size: BLOCK_SIZE,
        chunks: vec![chunk],
        created_at_ms: NOW as i64,
        enc: None,
    };
    let bytes = manifest.encode(1 << 20).unwrap();
    let sha = sha256_hex(&bytes);
    (bytes, sha)
}

fn zero_manifest(generation: u64, parent: Option<u64>) -> (Vec<u8>, String) {
    zero_manifest_at(generation, parent, NOW as i64)
}

fn zero_manifest_at(generation: u64, parent: Option<u64>, created_at_ms: i64) -> (Vec<u8>, String) {
    let manifest = Manifest {
        format: 1,
        file_ref: FileRef::of_key(KEY),
        generation,
        parent_generation: parent,
        size: 0,
        chunk_size: CHUNK_SIZE,
        block_size: BLOCK_SIZE,
        chunks: Vec::new(),
        created_at_ms,
        enc: None,
    };
    let bytes = manifest.encode(1 << 20).unwrap();
    let sha = sha256_hex(&bytes);
    (bytes, sha)
}

fn head_record(file_ref: &FileRef, generation: u64, sha: &str, size: u64) -> HeadRecord {
    HeadRecord {
        format: HEAD_FORMAT_VERSION,
        epoch: EPOCH.to_owned(),
        file_ref: file_ref.clone(),
        generation,
        manifest_key: format!(
            ".s3drive/chunks/manifests/{}/{generation:020}.cbor",
            file_ref.as_str()
        ),
        manifest_sha256: sha.to_owned(),
        size,
        chunk_size: CHUNK_SIZE,
        deleted: false,
        committed_at_ms: NOW as i64,
    }
}

fn txn_record(
    id: &str,
    kind: TxnKind,
    file_ref: &FileRef,
    base: u64,
    state: TxnState,
    sha: Option<&str>,
    size: u64,
) -> TxnRecord {
    TxnRecord {
        format: TXN_FORMAT_VERSION,
        id: id.to_owned(),
        kind,
        file_ref: file_ref.clone(),
        file_key: KEY.to_owned(),
        base_generation: base,
        new_generation: base + 1,
        state,
        manifest_sha256: sha.map(str::to_owned),
        size,
        updated_at_ms: NOW as i64,
    }
}

/// Open a `chunk_transactions` row and carry it to `state` (prepare..verify).
fn open_txn(
    world: &mut World,
    id: &str,
    kind: TxnKind,
    base: u64,
    target: TxnState,
    upload_id: Option<&str>,
) {
    open_txn_for(world, id, KEY, kind, base, target, upload_id);
}

fn open_txn_for(
    world: &mut World,
    id: &str,
    file_key: &str,
    kind: TxnKind,
    base: u64,
    target: TxnState,
    upload_id: Option<&str>,
) {
    let mut start =
        TxnStart::new(kind, file_key, base, CHUNK_SIZE, CONTENT.len() as u64, NOW).with_id(id);
    if let Some(upload_id) = upload_id {
        start = start.multipart(upload_id);
    }
    world
        .catalog
        .write_immediate(|tx| begin_txn(tx, &start))
        .unwrap();
    let steps = [TxnState::Generate, TxnState::Upload, TxnState::Verify];
    for next in steps {
        if target == TxnState::Prepare {
            break;
        }
        world
            .catalog
            .write_immediate(|tx| advance_txn(tx, id, next, NOW))
            .unwrap();
        if next == target {
            break;
        }
    }
}

// ---------------------------------------------------------------------------
// piece intents
// ---------------------------------------------------------------------------

#[tokio::test]
async fn write_piece_adopts_existing_bytes_and_second_pass_is_idempotent() {
    let mut w = World::new();
    let (chunk, checksum) = w.insert_chunk('a', CONTENT, true);
    let physical = raw_key(&chunk);
    let etag = w.m1.put_external(physical.as_str(), CONTENT);
    let seq = w.begin_intent(
        write_intent(&chunk, &checksum, CONTENT.len() as u64, "m1", &physical),
        Some("m1"),
    );
    w.age_intent(seq, NOW - 120_000);

    let opts = w.opts();
    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(report.intents.len(), 1);
    assert_eq!(report.intents[0].outcome, IntentRecoveryOutcome::Adopted);
    assert_eq!(report.adopted, 1);
    assert_eq!(report.rolled_forward, 1);
    assert_eq!(report.changes, 1);
    assert_eq!(w.intent(seq).state, PieceIntentState::Committed);
    assert_eq!(w.reservations(), 0);
    let pieces = w
        .catalog
        .read(|conn| pieces_of_chunk(conn, &chunk))
        .unwrap();
    assert_eq!(pieces.len(), 1);
    assert_eq!(pieces[0].member_id, "m1");
    assert_eq!(pieces[0].member_etag.as_deref(), Some(etag.as_str()));
    assert_eq!(pieces[0].state, PieceState::Present);

    let second = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(second.intents.len(), 0);
    assert_eq!(second.txns.len(), 0);
    assert_eq!(second.changes, 0);
}

#[tokio::test]
async fn write_piece_absent_rolls_back_and_foreign_bytes_flag() {
    let mut w = World::new();
    let (chunk, checksum) = w.insert_chunk('b', CONTENT, true);
    let absent_seq = w.begin_intent(
        write_intent(
            &chunk,
            &checksum,
            CONTENT.len() as u64,
            "m1",
            "s3drive/chunks/r/00/bbbb",
        ),
        Some("m1"),
    );
    w.age_intent(absent_seq, NOW - 120_000);
    let foreign_physical = "s3drive/chunks/r/00/bbbc";
    w.m2.put_external(foreign_physical, b"foreign object");
    let foreign_seq = w.begin_intent(
        write_intent(
            &chunk,
            &checksum,
            CONTENT.len() as u64,
            "m2",
            foreign_physical,
        ),
        Some("m2"),
    );
    w.age_intent(foreign_seq, NOW - 120_000);

    let opts = w.opts();

    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    let by_seq = |seq: u64| {
        report
            .intents
            .iter()
            .find(|entry| entry.seq == seq)
            .unwrap()
    };
    assert_eq!(
        by_seq(absent_seq).outcome,
        IntentRecoveryOutcome::RolledBack
    );
    assert_eq!(by_seq(foreign_seq).outcome, IntentRecoveryOutcome::Flagged);
    assert_eq!(report.rolled_back, 1);
    assert_eq!(report.flagged, 1);
    assert_eq!(w.intent(absent_seq).state, PieceIntentState::Abandoned);
    assert_eq!(w.intent(foreign_seq).state, PieceIntentState::Failed);
    assert_eq!(w.reservations(), 0);
    assert!(
        w.catalog
            .read(|conn| pieces_of_chunk(conn, &chunk))
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        w.m2.object(foreign_physical).unwrap().as_ref(),
        b"foreign object",
        "foreign object untouched"
    );

    let opts = w.opts();

    let second = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(second.changes, 0);
    assert_eq!(
        second.intents.len(),
        0,
        "the failed intent was touched into the live window; a later pass picks it up again"
    );
}

#[tokio::test]
async fn write_piece_unreachable_member_stays_pending() {
    let mut w = World::new();
    let (chunk, checksum) = w.insert_chunk('c', CONTENT, true);
    let physical = "s3drive/chunks/r/00/cccc";
    w.m1.put_external(physical, CONTENT);
    let seq = w.begin_intent(
        write_intent(&chunk, &checksum, CONTENT.len() as u64, "m3", physical),
        Some("m3"),
    );
    w.age_intent(seq, NOW - 120_000);

    // m3 is not in the options: unreachable
    let opts = w.opts();
    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(
        report.intents[0].outcome,
        IntentRecoveryOutcome::LeftPending
    );
    assert_eq!(report.left_pending, 1);
    assert_eq!(report.changes, 0);
    assert_eq!(w.intent(seq).state, PieceIntentState::Pending);
    assert_eq!(w.reservations(), 1);
}

#[tokio::test]
async fn future_stamp_is_stale_and_live_intent_is_skipped() {
    let mut w = World::new();
    let (chunk, checksum) = w.insert_chunk('d', CONTENT, true);
    let future_physical = raw_key(&chunk);
    w.m1.put_external(future_physical.as_str(), CONTENT);
    let future = w.begin_intent(
        write_intent(
            &chunk,
            &checksum,
            CONTENT.len() as u64,
            "m1",
            &future_physical,
        ),
        None,
    );
    w.age_intent(future, NOW + 5_000);

    let live_physical = "s3drive/chunks/r/00/ddde";
    w.m2.put_external(live_physical, CONTENT);
    let live = w.begin_intent(
        write_intent(&chunk, &checksum, CONTENT.len() as u64, "m2", live_physical),
        None,
    );
    w.age_intent(live, NOW - 1_000);

    let opts = w.opts();

    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(
        report.intents.len(),
        1,
        "only the future-stamped row is outside the live window"
    );
    assert_eq!(report.intents[0].seq, future);
    assert_eq!(report.intents[0].outcome, IntentRecoveryOutcome::Adopted);
    assert_eq!(w.intent(future).state, PieceIntentState::Committed);
    assert_eq!(w.intent(live).state, PieceIntentState::Pending);
}

#[tokio::test]
async fn move_piece_finishes_swap_and_deletes_source_under_its_etag() {
    let mut w = World::new();
    let (chunk, checksum) = w.insert_chunk('e', CONTENT, true);
    let src = raw_key(&chunk);
    let dst = raw_key(&chunk);
    let src_etag = w.m1.put_external(src.as_str(), CONTENT);
    let dst_etag = w.m2.put_external(dst.as_str(), CONTENT);
    w.insert_piece(
        &chunk,
        &checksum,
        "m1",
        &src,
        Some(&src_etag),
        CONTENT.len() as u64,
    );
    let seq = w.begin_intent(
        move_intent(
            &chunk,
            &checksum,
            CONTENT.len() as u64,
            "m1",
            &src,
            &src_etag,
            "m2",
            &dst,
        ),
        Some("m2"),
    );
    w.age_intent(seq, NOW - 120_000);

    let opts = w.opts();

    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(report.intents[0].outcome, IntentRecoveryOutcome::Settled);
    assert_eq!(w.intent(seq).state, PieceIntentState::Committed);
    let pieces = w
        .catalog
        .read(|conn| pieces_of_chunk(conn, &chunk))
        .unwrap();
    assert_eq!(pieces.len(), 1);
    assert_eq!(pieces[0].member_id, "m2");
    assert_eq!(pieces[0].member_etag.as_deref(), Some(dst_etag.as_str()));
    assert!(w.m1.object(&src).is_none(), "source deleted under its etag");
    assert!(w.m2.object(&dst).is_some());
    assert_eq!(w.reservations(), 0);
}

#[tokio::test]
async fn move_piece_absent_destination_rolls_back_and_etag_mismatch_flags() {
    let mut w = World::new();
    let (chunk, checksum) = w.insert_chunk('f', CONTENT, true);
    let src = raw_key(&chunk);
    let src_etag = w.m1.put_external(&src, CONTENT);
    w.insert_piece(
        &chunk,
        &checksum,
        "m1",
        &src,
        Some(&src_etag),
        CONTENT.len() as u64,
    );

    let absent = w.begin_intent(
        move_intent(
            &chunk,
            &checksum,
            CONTENT.len() as u64,
            "m1",
            &src,
            &src_etag,
            "m2",
            "s3drive/chunks/r/00/fff0",
        ),
        Some("m2"),
    );
    w.age_intent(absent, NOW - 120_000);

    // destination matches, source etag moved: flag, delete nothing
    let moved_physical = "s3drive/chunks/r/00/fff1";
    w.m2.put_external(moved_physical, CONTENT);
    let moved_src = "s3drive/chunks/r/00/fff2";
    let old_etag = w.m1.put_external(moved_src, CONTENT);
    w.m1.put_external(moved_src, CONTENT); // new etag
    let moved_seq = w.begin_intent(
        move_intent(
            &chunk,
            &checksum,
            CONTENT.len() as u64,
            "m1",
            moved_src,
            &old_etag,
            "m2",
            moved_physical,
        ),
        Some("m2"),
    );
    w.age_intent(moved_seq, NOW - 120_000);

    let opts = w.opts();

    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    let by_seq = |seq: u64| {
        report
            .intents
            .iter()
            .find(|entry| entry.seq == seq)
            .unwrap()
    };
    assert_eq!(by_seq(absent).outcome, IntentRecoveryOutcome::RolledBack);
    assert_eq!(by_seq(moved_seq).outcome, IntentRecoveryOutcome::Flagged);
    assert!(w.m1.object(&src).is_some(), "source untouched on rollback");
    assert!(
        w.m1.object(moved_src).is_some(),
        "moved-etag source never deleted"
    );
    assert!(w.m2.object(moved_physical).is_some());
    assert_eq!(w.intent(moved_seq).state, PieceIntentState::Failed);
}

#[tokio::test]
async fn move_piece_source_gone_adopts_destination_and_offline_source_left_pending() {
    let mut w = World::new();
    let (chunk, checksum) = w.insert_chunk('g', CONTENT, true);
    let src = raw_key(&chunk);
    let src_etag = w.m1.put_external(&src, CONTENT);
    w.m1.remove(&src);
    let dst = raw_key(&chunk);
    w.m2.put_external(&dst, CONTENT);
    w.insert_piece(
        &chunk,
        &checksum,
        "m1",
        &src,
        Some(&src_etag),
        CONTENT.len() as u64,
    );
    let gone = w.begin_intent(
        move_intent(
            &chunk,
            &checksum,
            CONTENT.len() as u64,
            "m1",
            &src,
            &src_etag,
            "m2",
            &dst,
        ),
        Some("m2"),
    );
    w.age_intent(gone, NOW - 120_000);

    let opts = w.opts();

    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(report.intents[0].outcome, IntentRecoveryOutcome::Settled);
    let pieces = w
        .catalog
        .read(|conn| pieces_of_chunk(conn, &chunk))
        .unwrap();
    assert_eq!(pieces.len(), 1);
    assert_eq!(pieces[0].member_id, "m2");

    // offline source: destination matches, source member not registered
    let (chunk2, checksum2) = w.insert_chunk('o', CONTENT, true);
    let offline_src = raw_key(&chunk2);
    w.insert_piece(
        &chunk2,
        &checksum2,
        "m1",
        &offline_src,
        Some("\"e-off\""),
        CONTENT.len() as u64,
    );
    let offline_dst = raw_key(&chunk2);
    w.m2.put_external(&offline_dst, CONTENT);
    let seq = w.begin_intent(
        move_intent(
            &chunk2,
            &checksum2,
            CONTENT.len() as u64,
            "m3",
            &offline_src,
            "\"e-off\"",
            "m2",
            &offline_dst,
        ),
        Some("m2"),
    );
    w.age_intent(seq, NOW - 120_000);
    let opts = RecoveryOptions::new(NOW)
        .with_stale_before(STALE_BEFORE)
        .with_member("m2", w.m2.clone());
    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(
        report.intents[0].outcome,
        IntentRecoveryOutcome::LeftPending
    );
    assert_eq!(w.intent(seq).state, PieceIntentState::Pending);
}

#[tokio::test]
async fn delete_piece_absents_source_confirms_delete_and_etag_mismatch_never_deletes() {
    let mut w = World::new();
    let (chunk, checksum) = w.insert_chunk('h', CONTENT, true);
    // source already gone from the member -> the row delete commits
    let gone = raw_key(&chunk);
    w.insert_piece(
        &chunk,
        &checksum,
        "m1",
        &gone,
        Some("\"e-g\""),
        CONTENT.len() as u64,
    );
    let absent_seq = w.begin_intent(
        delete_intent(
            &chunk,
            &checksum,
            CONTENT.len() as u64,
            "m1",
            &gone,
            "\"e-g\"",
        ),
        None,
    );
    w.age_intent(absent_seq, NOW - 120_000);

    let opts = w.opts();

    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(report.intents[0].outcome, IntentRecoveryOutcome::Settled);
    assert!(
        w.catalog
            .read(|conn| pieces_of_chunk(conn, &chunk))
            .unwrap()
            .is_empty()
    );

    // matching etag -> conditional delete runs and the row goes
    let (chunk2, checksum2) = w.insert_chunk('i', CONTENT, true);
    let live = raw_key(&chunk2);
    let etag = w.m1.put_external(&live, CONTENT);
    w.insert_piece(
        &chunk2,
        &checksum2,
        "m1",
        &live,
        Some(&etag),
        CONTENT.len() as u64,
    );
    let seq = w.begin_intent(
        delete_intent(
            &chunk2,
            &checksum2,
            CONTENT.len() as u64,
            "m1",
            &live,
            &etag,
        ),
        None,
    );
    w.age_intent(seq, NOW - 120_000);
    let opts = w.opts();
    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(report.intents[0].outcome, IntentRecoveryOutcome::Settled);
    assert!(w.m1.object(&live).is_none());
    assert!(
        w.catalog
            .read(|conn| pieces_of_chunk(conn, &chunk2))
            .unwrap()
            .is_empty()
    );

    // moved etag -> flagged, object and row stay
    let (chunk3, checksum3) = w.insert_chunk('j', CONTENT, true);
    let moved = raw_key(&chunk3);
    let old_etag = w.m1.put_external(&moved, CONTENT);
    w.m1.put_external(&moved, CONTENT);
    w.insert_piece(
        &chunk3,
        &checksum3,
        "m1",
        &moved,
        Some(&old_etag),
        CONTENT.len() as u64,
    );
    let seq = w.begin_intent(
        delete_intent(
            &chunk3,
            &checksum3,
            CONTENT.len() as u64,
            "m1",
            &moved,
            &old_etag,
        ),
        None,
    );
    w.age_intent(seq, NOW - 120_000);
    let opts = w.opts();
    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(report.intents[0].outcome, IntentRecoveryOutcome::Flagged);
    assert_eq!(w.intent(seq).state, PieceIntentState::Failed);
    assert!(
        w.m1.object(&moved).is_some(),
        "foreign etag is never deleted"
    );
    assert_eq!(
        w.catalog
            .read(|conn| pieces_of_chunk(conn, &chunk3))
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn delete_piece_offline_member_left_pending() {
    let mut w = World::new();
    let (chunk, checksum) = w.insert_chunk('k', CONTENT, true);
    let physical = raw_key(&chunk);
    let etag = w.m1.put_external(&physical, CONTENT);
    w.insert_piece(
        &chunk,
        &checksum,
        "m1",
        &physical,
        Some(&etag),
        CONTENT.len() as u64,
    );
    let seq = w.begin_intent(
        delete_intent(
            &chunk,
            &checksum,
            CONTENT.len() as u64,
            "m1",
            &physical,
            &etag,
        ),
        None,
    );
    w.age_intent(seq, NOW - 120_000);
    let opts = RecoveryOptions::new(NOW).with_stale_before(STALE_BEFORE);
    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(
        report.intents[0].outcome,
        IntentRecoveryOutcome::LeftPending
    );
    assert_eq!(w.intent(seq).state, PieceIntentState::Pending);
    assert!(w.m1.object(&physical).is_some());
}

#[tokio::test]
async fn corrupt_intent_row_is_flagged_and_cancel_changes_nothing() {
    let mut w = World::new();
    w.catalog
        .write_immediate(|tx| -> Result<(), TxnError> {
            tx.execute(
                "INSERT INTO piece_journal(op, chunk_id, piece_index, dst_member, dst_physical,
                        bytes, checksum, state, attempts, created_at_ms, touched_at_ms, detail)
                 VALUES ('write_piece','not-a-chunk-id',0,'m1','s3drive/chunks/r/x',1,
                         'sha256:AAAA','pending',0,?1,?1,NULL)",
                rusqlite::params![(NOW - 120_000) as i64],
            )?;
            Ok(())
        })
        .unwrap();
    let opts = w.opts();
    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(report.intents.len(), 1);
    assert_eq!(report.intents[0].outcome, IntentRecoveryOutcome::Flagged);
    assert_eq!(report.intents[0].op, None);

    let (chunk, checksum) = w.insert_chunk('l', CONTENT, true);
    let physical = "s3drive/chunks/r/00/llll";
    w.m1.put_external(physical, CONTENT);
    let seq = w.begin_intent(
        write_intent(&chunk, &checksum, CONTENT.len() as u64, "m1", physical),
        None,
    );
    w.age_intent(seq, NOW - 120_000);
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    let opts = w.opts();
    let error = recover(&mut w.catalog, &w.plane, &opts, cancelled)
        .await
        .unwrap_err();
    assert!(
        matches!(error, TxnError::Control(ControlError::Cancelled)),
        "got {error:?}"
    );
    assert_eq!(w.intent(seq).state, PieceIntentState::Pending);
    assert!(
        w.catalog
            .read(|conn| pieces_of_chunk(conn, &chunk))
            .unwrap()
            .is_empty()
    );
}

// ---------------------------------------------------------------------------
// chunk transactions
// ---------------------------------------------------------------------------

#[tokio::test]
async fn prepare_generate_upload_verify_roll_back_and_drop_unready_chunks() {
    let mut w = World::new();
    open_txn_for(
        &mut w,
        "txn-prep",
        "s3drive/data/prep.bin",
        TxnKind::Put,
        0,
        TxnState::Prepare,
        None,
    );
    let file_ref = FileRef::of_key(KEY);
    w.plane
        .write_txn(
            &txn_record(
                "txn-prep",
                TxnKind::Put,
                &file_ref,
                0,
                TxnState::Prepare,
                None,
                0,
            ),
            None,
            token(),
        )
        .await
        .unwrap();

    // generate with an unready chunk row and no pieces: the row goes on rollback
    open_txn_for(
        &mut w,
        "txn-gen",
        "s3drive/data/gen.bin",
        TxnKind::Put,
        0,
        TxnState::Generate,
        None,
    );
    let (chunk, checksum) = w.insert_chunk('m', CONTENT, false);
    w.catalog
        .write_immediate(|tx| -> Result<(), TxnError> {
            tx.execute(
                "INSERT INTO chunk_txn_chunks(txn_id, chunk_index, chunk_id, size, checksum,
                        encoding, copies, state)
                 VALUES ('txn-gen', 0, ?1, ?2, ?3, 'raw', 1, 'planned')",
                rusqlite::params![chunk.as_str(), CONTENT.len() as i64, checksum.to_string(),],
            )?;
            Ok(())
        })
        .unwrap();

    open_txn_for(
        &mut w,
        "txn-upload",
        "s3drive/data/up.bin",
        TxnKind::Put,
        0,
        TxnState::Upload,
        None,
    );
    open_txn_for(
        &mut w,
        "txn-verify",
        "s3drive/data/vr.bin",
        TxnKind::Put,
        0,
        TxnState::Verify,
        None,
    );

    let opts = w.opts();

    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(report.txns.len(), 4);
    for entry in &report.txns {
        assert_eq!(entry.outcome, TxnRecoveryOutcome::RolledBack, "{entry:?}");
    }
    for id in ["txn-prep", "txn-gen", "txn-upload", "txn-verify"] {
        let row = w
            .catalog
            .read_with(|conn| txn_get(conn, id))
            .unwrap()
            .unwrap();
        assert_eq!(row.kind, CatalogTxnKind::Put, "kind untouched");
        assert_eq!(row.state, CatalogTxnState::Aborted, "row {id} aborted");
    }
    assert!(
        w.catalog
            .read_with(|conn| chunk_get(conn, &chunk))
            .unwrap()
            .is_none(),
        "unready chunk with no pieces removed"
    );
    // the control record for txn-prep is driven to aborted
    let (record, _) = w
        .plane
        .read_txn("txn-prep", token())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.state, TxnState::Aborted);

    let opts = w.opts();

    let second = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(second.changes, 0);
    assert_eq!(second.txns.len(), 0);
}

#[tokio::test]
async fn multipart_with_open_upload_is_left_for_fs() {
    let mut w = World::new();
    let upload_id = "chk1:open-upload";
    open_txn(
        &mut w,
        "txn-mp",
        TxnKind::Multipart,
        0,
        TxnState::Upload,
        Some(upload_id),
    );
    let file_ref = FileRef::of_key(KEY);
    w.catalog
        .write_immediate(|tx| -> Result<(), TxnError> {
            tx.execute(
                "INSERT INTO chunk_uploads(upload_id, file_key, file_ref, base_generation,
                        new_generation, base_etag, chunk_size, protection, state, bytes_received,
                        chunks_finalized, spool_dir, created_at_ms, touched_at_ms)
                 VALUES (?1, ?2, ?3, 0, 1, NULL, ?4, 'single', 'open', 0, 0, NULL, ?5, ?5)",
                rusqlite::params![
                    upload_id,
                    KEY,
                    file_ref.as_str(),
                    CHUNK_SIZE as i64,
                    NOW as i64
                ],
            )?;
            Ok(())
        })
        .unwrap();
    let opts = w.opts();
    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(report.txns[0].outcome, TxnRecoveryOutcome::LeftForFs);
    assert_eq!(report.left_for_fs, 1);
    assert_eq!(report.changes, 0);
    let row = w
        .catalog
        .read_with(|conn| txn_get(conn, "txn-mp"))
        .unwrap()
        .unwrap();
    assert_eq!(row.state, CatalogTxnState::Upload);
}

#[tokio::test]
async fn commit_head_ours_rolls_forward_and_settles_control_and_journal() {
    let mut w = World::new();
    let (chunk, checksum) = w.insert_chunk('n', CONTENT, true);
    let physical = raw_key(&chunk);
    let etag1 = w.m1.put_external(&physical, CONTENT);
    w.insert_piece(
        &chunk,
        &checksum,
        "m1",
        &physical,
        Some(&etag1),
        CONTENT.len() as u64,
    );
    let file_ref = FileRef::of_key(KEY);
    let (bytes, sha) = manifest_with_chunk('n', CONTENT, 1, None);
    let manifest_key = w.plane.manifest_key(&file_ref, 1);
    w.plane
        .put_manifest(&bytes, &file_ref, 1, token())
        .await
        .unwrap();

    open_txn(&mut w, "txn-ours", TxnKind::Put, 0, TxnState::Verify, None);
    mark_txn_commit_in(
        &mut w.catalog,
        "txn-ours",
        &manifest_key,
        &sha,
        CONTENT.len() as u64,
        NOW,
    )
    .unwrap();
    // the control record is still at PREPARE: recovery has to catch it up
    w.plane
        .write_txn(
            &txn_record(
                "txn-ours",
                TxnKind::Put,
                &file_ref,
                0,
                TxnState::Prepare,
                None,
                CONTENT.len() as u64,
            ),
            None,
            token(),
        )
        .await
        .unwrap();
    // head was published before the crash: lost answer window
    w.plane
        .publish_head(
            &head_record(&file_ref, 1, &sha, CONTENT.len() as u64),
            None,
            token(),
        )
        .await
        .unwrap();

    let opts = w.opts();

    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(report.txns.len(), 1);
    assert_eq!(report.txns[0].outcome, TxnRecoveryOutcome::RolledForward);
    assert_eq!(report.rolled_forward, 1);
    assert!(report.changes > 0);

    let row = w
        .catalog
        .read_with(|conn| txn_get(conn, "txn-ours"))
        .unwrap()
        .unwrap();
    assert_eq!(row.state, CatalogTxnState::Complete);
    let file = w.catalog.read(|conn| file_get(conn, KEY)).unwrap().unwrap();
    assert_eq!(file.generation, 1);
    assert_eq!(file.manifest_sha256.as_deref(), Some(sha.as_str()));
    let refs = w
        .catalog
        .read(|conn| refs_of_generation(conn, KEY, 1))
        .unwrap();
    assert_eq!(refs.len(), 1);
    assert_eq!(refs[0].chunk_id, chunk);
    assert_eq!(w.catalog.seq().unwrap(), 1);

    let (record, _) = w
        .plane
        .read_txn("txn-ours", token())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.state, TxnState::Complete);
    assert_eq!(record.manifest_sha256.as_deref(), Some(sha.as_str()));
    let journal = w
        .plane
        .read_journal_record(1, token())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(journal.kind, JournalKind::FileCommit);
    let payload = FileCommitPayload::from_json(&journal.payload).unwrap();
    assert_eq!(payload.generation, 1);
    assert_eq!(payload.file_key, KEY);
    assert_eq!(payload.manifest_sha256, sha);
    assert_eq!(payload.format, FILE_COMMIT_PAYLOAD_FORMAT);

    let opts = w.opts();

    let second = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(second.changes, 0);
    assert_eq!(second.txns.len(), 0);
}

#[tokio::test]
async fn commit_head_at_base_rolls_back_and_foreign_head_is_conflict_lost() {
    let mut w = World::new();
    let file_ref = FileRef::of_key(KEY);
    let (bytes, sha) = zero_manifest(1, None);
    let manifest_key = w.plane.manifest_key(&file_ref, 1);
    w.plane
        .put_manifest(&bytes, &file_ref, 1, token())
        .await
        .unwrap();

    // crash after manifest PUT, before head PUT: head absent -> rollback
    open_txn(
        &mut w,
        "txn-orphan",
        TxnKind::Put,
        0,
        TxnState::Verify,
        None,
    );
    mark_txn_commit_in(&mut w.catalog, "txn-orphan", &manifest_key, &sha, 0, NOW).unwrap();
    let opts = w.opts();
    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(report.txns[0].outcome, TxnRecoveryOutcome::RolledBack);
    let row = w
        .catalog
        .read_with(|conn| txn_get(conn, "txn-orphan"))
        .unwrap()
        .unwrap();
    assert_eq!(row.state, CatalogTxnState::Aborted);
    assert!(
        w.catalog
            .read(|conn| file_get(conn, KEY))
            .unwrap()
            .is_none()
    );
    assert!(
        w.bucket.object(&manifest_key).is_some(),
        "orphan manifest left for sweep"
    );

    // a foreign writer published another head at generation 1
    let (other_bytes, other_sha) = zero_manifest_at(1, None, NOW as i64 + 1);
    let _ = other_bytes;
    let mut foreign = head_record(&file_ref, 1, &other_sha, 0);
    foreign.manifest_key = manifest_key.clone();
    w.plane.publish_head(&foreign, None, token()).await.unwrap();

    open_txn(&mut w, "txn-lost", TxnKind::Put, 0, TxnState::Verify, None);
    mark_txn_commit_in(&mut w.catalog, "txn-lost", &manifest_key, &sha, 0, NOW).unwrap();
    let opts = w.opts();
    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(report.txns[0].outcome, TxnRecoveryOutcome::ConflictLost);
    assert_eq!(report.conflicts_lost, 1);
    let row = w
        .catalog
        .read_with(|conn| txn_get(conn, "txn-lost"))
        .unwrap()
        .unwrap();
    assert_eq!(row.state, CatalogTxnState::Aborted);
    let file = w.catalog.read(|conn| file_get(conn, KEY)).unwrap();
    assert!(file.is_none(), "nothing local applied for a lost conflict");
}

#[tokio::test]
async fn head_unreachable_stays_pending_until_the_member_answers() {
    let mut w = World::new();
    let file_ref = FileRef::of_key(KEY);
    let (bytes, sha) = zero_manifest(1, None);
    let manifest_key = w.plane.manifest_key(&file_ref, 1);
    w.plane
        .put_manifest(&bytes, &file_ref, 1, token())
        .await
        .unwrap();
    open_txn(
        &mut w,
        "txn-offline",
        TxnKind::Put,
        0,
        TxnState::Verify,
        None,
    );
    mark_txn_commit_in(&mut w.catalog, "txn-offline", &manifest_key, &sha, 0, NOW).unwrap();
    w.bucket.fail_gets_under(".s3drive/chunks/heads/");

    let opts = w.opts();

    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(report.txns[0].outcome, TxnRecoveryOutcome::LeftPending);
    assert_eq!(report.left_pending, 1);
    let row = w
        .catalog
        .read_with(|conn| txn_get(conn, "txn-offline"))
        .unwrap()
        .unwrap();
    assert_eq!(row.state, CatalogTxnState::Commit);

    w.bucket.allow_puts();
    w.bucket.fail_gets_under("never-matches");
    let opts = w.opts();
    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(report.txns[0].outcome, TxnRecoveryOutcome::RolledBack);
    let row = w
        .catalog
        .read_with(|conn| txn_get(conn, "txn-offline"))
        .unwrap()
        .unwrap();
    assert_eq!(row.state, CatalogTxnState::Aborted);
}

#[tokio::test]
async fn manifest_collision_during_roll_forward_is_typed_and_leaves_row_commit() {
    let mut w = World::new();
    let file_ref = FileRef::of_key(KEY);
    let (bytes, sha) = zero_manifest(1, None);
    let manifest_key = w.plane.manifest_key(&file_ref, 1);
    w.plane
        .put_manifest(&bytes, &file_ref, 1, token())
        .await
        .unwrap();
    w.plane
        .publish_head(&head_record(&file_ref, 1, &sha, 0), None, token())
        .await
        .unwrap();
    open_txn(
        &mut w,
        "txn-collide",
        TxnKind::Put,
        0,
        TxnState::Verify,
        None,
    );
    mark_txn_commit_in(&mut w.catalog, "txn-collide", &manifest_key, &sha, 0, NOW).unwrap();
    // tamper the manifest bytes so the head's sha no longer verifies
    w.bucket.tamper(&manifest_key, |data| {
        let mut bytes = data.to_vec();
        let last = bytes.len() - 1;
        bytes[last] ^= 0x01;
        bytes
    });
    let opts = w.opts();
    let error = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap_err();
    assert!(
        matches!(error, TxnError::Control(ControlError::Corrupt { .. })),
        "got {error:?}"
    );
    let row = w
        .catalog
        .read_with(|conn| txn_get(conn, "txn-collide"))
        .unwrap()
        .unwrap();
    assert_eq!(row.state, CatalogTxnState::Commit);
    assert!(
        w.catalog
            .read(|conn| file_get(conn, KEY))
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn complete_row_behind_control_record_is_reconciled_and_journaled() {
    let mut w = World::new();
    let file_ref = FileRef::of_key(KEY);
    let (bytes, sha) = zero_manifest(1, None);
    let manifest_key = w.plane.manifest_key(&file_ref, 1);
    w.plane
        .put_manifest(&bytes, &file_ref, 1, token())
        .await
        .unwrap();
    open_txn_for(
        &mut w,
        "txn-done",
        "s3drive/data/stray.bin",
        TxnKind::Put,
        0,
        TxnState::Verify,
        None,
    );
    let start = TxnStart::new(TxnKind::Put, KEY, 0, CHUNK_SIZE, 0, NOW).with_id("txn-done2");
    w.catalog
        .write_immediate(|tx| begin_txn(tx, &start))
        .unwrap();
    for next in [TxnState::Generate, TxnState::Upload, TxnState::Verify] {
        w.catalog
            .write_immediate(|tx| advance_txn(tx, "txn-done2", next, NOW))
            .unwrap();
    }
    mark_txn_commit_in(&mut w.catalog, "txn-done2", &manifest_key, &sha, 0, NOW).unwrap();
    let commit = GenerationCommit {
        file_key: KEY.to_owned(),
        file_ref: CatalogFileRef::parse(file_ref.as_str()).unwrap(),
        base_generation: 0,
        manifest_key: manifest_key.clone(),
        manifest_sha256: sha.clone(),
        size: 0,
        chunk_size: CHUNK_SIZE,
        head_etag: None,
        refs: Vec::new(),
        now_ms: NOW,
    };
    let complete = TxnComplete {
        txn_id: "txn-done2",
        control_etag: None,
        now_ms: NOW,
    };
    commit_transaction(&mut w.catalog, commit, &complete).unwrap();
    // the control record never got past PREPARE and the journal is missing
    w.plane
        .write_txn(
            &txn_record(
                "txn-done2",
                TxnKind::Put,
                &file_ref,
                0,
                TxnState::Prepare,
                None,
                0,
            ),
            None,
            token(),
        )
        .await
        .unwrap();

    let opts = w.opts();

    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    // the stray open rows from the setup are rolled back; the complete row is
    // settled on the control plane and journaled
    assert!(report.changes > 0);
    let (record, _) = w
        .plane
        .read_txn("txn-done2", token())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.state, TxnState::Complete);
    assert_eq!(record.manifest_sha256.as_deref(), Some(sha.as_str()));
    let journal = w
        .plane
        .read_journal_record(1, token())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(journal.kind, JournalKind::FileCommit);
    assert_eq!(w.catalog.seq().unwrap(), 1);

    let opts = w.opts();

    let second = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(second.changes, 0);
}

#[tokio::test]
async fn terminal_control_record_with_missing_journal_is_reappended() {
    let mut w = World::new();
    let file_ref = FileRef::of_key(KEY);
    let (bytes, sha) = zero_manifest(1, None);
    let manifest_key = w.plane.manifest_key(&file_ref, 1);
    w.plane
        .put_manifest(&bytes, &file_ref, 1, token())
        .await
        .unwrap();
    let start = TxnStart::new(TxnKind::Put, KEY, 0, CHUNK_SIZE, 0, NOW).with_id("txn-debt");
    w.catalog
        .write_immediate(|tx| begin_txn(tx, &start))
        .unwrap();
    for next in [TxnState::Generate, TxnState::Upload, TxnState::Verify] {
        w.catalog
            .write_immediate(|tx| advance_txn(tx, "txn-debt", next, NOW))
            .unwrap();
    }
    mark_txn_commit_in(&mut w.catalog, "txn-debt", &manifest_key, &sha, 0, NOW).unwrap();
    commit_transaction(
        &mut w.catalog,
        GenerationCommit {
            file_key: KEY.to_owned(),
            file_ref: CatalogFileRef::parse(file_ref.as_str()).unwrap(),
            base_generation: 0,
            manifest_key: manifest_key.clone(),
            manifest_sha256: sha.clone(),
            size: 0,
            chunk_size: CHUNK_SIZE,
            head_etag: None,
            refs: Vec::new(),
            now_ms: NOW,
        },
        &TxnComplete {
            txn_id: "txn-debt",
            control_etag: None,
            now_ms: NOW,
        },
    )
    .unwrap();
    w.plane
        .write_txn(
            &txn_record(
                "txn-debt",
                TxnKind::Put,
                &file_ref,
                0,
                TxnState::Complete,
                Some(&sha),
                0,
            ),
            None,
            token(),
        )
        .await
        .unwrap();

    let opts = w.opts();

    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(report.journal_behind, 0);
    assert!(report.changes > 0);
    let journal = w
        .plane
        .read_journal_record(1, token())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(journal.kind, JournalKind::FileCommit);
    assert!(
        w.plane
            .read_journal_record(2, token())
            .await
            .unwrap()
            .is_none()
    );

    let opts = w.opts();

    let second = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(second.changes, 0);
    assert_eq!(second.journal_behind, 0);
}

#[tokio::test]
async fn delete_tombstone_republishes_the_deleted_head_and_journals_it() {
    let mut w = World::new();
    let file_ref = FileRef::of_key(KEY);
    let (bytes, sha1) = zero_manifest(1, None);
    w.plane
        .put_manifest(&bytes, &file_ref, 1, token())
        .await
        .unwrap();

    // generation 1 through the real publish protocol (journal seq 1 included)
    let start = TxnStart::new(TxnKind::Put, KEY, 0, CHUNK_SIZE, 0, NOW).with_id("txn-g1");
    let mut rec = txn_record(
        "txn-g1",
        TxnKind::Put,
        &file_ref,
        0,
        TxnState::Prepare,
        None,
        0,
    );
    let etag = w.plane.write_txn(&rec, None, token()).await.unwrap();
    w.catalog
        .write_immediate(|tx| begin_txn(tx, &start))
        .unwrap();
    for next in [TxnState::Generate, TxnState::Upload, TxnState::Verify] {
        w.catalog
            .write_immediate(|tx| advance_txn(tx, "txn-g1", next, NOW))
            .unwrap();
    }
    rec.state = TxnState::Verify;
    rec.updated_at_ms += 1;
    w.plane.write_txn(&rec, Some(&etag), token()).await.unwrap();
    let req = s3drive_transaction::PublishRequest {
        txn_id: "txn-g1",
        file_key: KEY,
        file_ref: &file_ref,
        base_generation: 0,
        prev_head_etag: None,
        manifest_bytes: &bytes,
        now_ms: NOW,
    };
    let outcome = s3drive_transaction::publish(&mut w.catalog, &w.plane, &req, token())
        .await
        .unwrap();
    assert_eq!(outcome.seq, 1);
    let head_etag = s3drive_core::Etag::new(outcome.head_etag.clone()).unwrap();

    // delete transaction: local tombstone written, head still at base gen 1
    let del_start = TxnStart::new(TxnKind::Delete, KEY, 1, CHUNK_SIZE, 0, NOW).with_id("txn-del");
    w.catalog
        .write_immediate(|tx| begin_txn(tx, &del_start))
        .unwrap();
    for next in [TxnState::Generate, TxnState::Upload, TxnState::Verify] {
        w.catalog
            .write_immediate(|tx| advance_txn(tx, "txn-del", next, NOW))
            .unwrap();
    }
    w.catalog
        .write_immediate(|tx| -> Result<(), TxnError> {
            tx.execute(
                "UPDATE chunk_transactions SET state = 'commit', manifest_sha256 = ?1 WHERE id = 'txn-del'",
                rusqlite::params![sha1],
            )?;
            Ok(())
        })
        .unwrap();
    w.plane
        .write_txn(
            &txn_record(
                "txn-del",
                TxnKind::Delete,
                &file_ref,
                1,
                TxnState::Commit,
                Some(&sha1),
                0,
            ),
            None,
            token(),
        )
        .await
        .unwrap();
    w.catalog
        .write_immediate(|tx| -> Result<(), TxnError> {
            tombstone_file(
                tx,
                FileTombstone {
                    file_key: KEY.to_owned(),
                    base_generation: 1,
                    head_etag: Some(head_etag.as_str().to_owned()),
                    now_ms: NOW,
                },
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(w.catalog.seq().unwrap(), 2);

    let opts = w.opts();

    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(report.txns.len(), 1);
    assert_eq!(report.txns[0].outcome, TxnRecoveryOutcome::RolledForward);
    let (head, _) = w
        .plane
        .read_head(&file_ref, token())
        .await
        .unwrap()
        .unwrap();
    assert!(head.deleted);
    assert_eq!(head.generation, 2);
    let row = w
        .catalog
        .read_with(|conn| txn_get(conn, "txn-del"))
        .unwrap()
        .unwrap();
    assert_eq!(row.state, CatalogTxnState::Complete);
    let journal = w
        .plane
        .read_journal_record(2, token())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(journal.kind, JournalKind::FileDelete);
    let payload = FileDeletePayload::from_json(&journal.payload).unwrap();
    assert_eq!(payload.format, FILE_DELETE_PAYLOAD_FORMAT);
    assert_eq!(payload.generation, 2);
    assert_eq!(payload.file_key, KEY);
    // the generation row for gen1 stays as history
    assert!(
        w.catalog
            .read(|conn| generation_get(conn, KEY, 1))
            .unwrap()
            .is_some()
    );

    let opts = w.opts();

    let second = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(second.changes, 0);
}

#[tokio::test]
async fn corrupt_txn_row_is_flagged_not_panicked() {
    let mut w = World::new();
    w.catalog
        .write_immediate(|tx| -> Result<(), TxnError> {
            tx.execute(
                "INSERT INTO chunk_transactions(id, kind, file_key, file_ref, upload_id,
                        base_generation, new_generation, state, chunk_size, size, manifest_key,
                        manifest_sha256, control_etag, detail, created_at_ms, touched_at_ms)
                 VALUES ('txn-bad', 'put', ?1, 'not-hex', NULL, 0, 1, 'prepare', ?2, 0, NULL,
                         NULL, NULL, NULL, ?3, ?3)",
                rusqlite::params![KEY, CHUNK_SIZE as i64, NOW as i64],
            )?;
            Ok(())
        })
        .unwrap();
    let opts = w.opts();
    let report = recover(&mut w.catalog, &w.plane, &opts, token())
        .await
        .unwrap();
    assert_eq!(report.txns.len(), 1);
    assert_eq!(report.txns[0].outcome, TxnRecoveryOutcome::Flagged);
    assert_eq!(report.txns[0].kind, None);
    assert_eq!(report.flagged, 1);
}

// silence unused catalog import noise in case a test is edited
#[allow(dead_code)]
fn _types(_: CatalogEncoding, _: [u8; 32]) {}
