//! T22: restore from the signed catalog snapshot and the journal above its
//! watermark, over the fake conditional bucket and real file-backed catalogs.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::sync::Arc;

use s3drive_catalog::pool::model::Checksum as CatalogChecksum;
use s3drive_catalog::pool::snapshots::{
    NewSnapshot, NewSnapshotRef, create_snapshot, new_snapshot_id, snapshot_add_ref,
};
use s3drive_catalog::pool::{
    ChunkEncoding as CatalogEncoding, ChunkId as CatalogChunkId, NewChunk, NewPiece, PoolCatalog,
    PoolMeta, piece_upsert,
};
use s3drive_core::{Checksum, ChecksumAlgorithm, Etag};
use s3drive_manifest::{
    BLOCK_SIZE, ChunkEncoding, ChunkId, Digest32, FileRef, HEAD_FORMAT_VERSION, HeadRecord,
    Manifest, ManifestChunk, blocks_digest_anchor,
};
use s3drive_transaction::{
    ControlError, PublishRequest, RestoreOptions, TXN_FORMAT_VERSION, TxnError, TxnKind, TxnRecord,
    TxnStart, TxnState, advance_txn, begin_txn, catalog_snapshot_body, publish, restore,
    restore_catalog,
};
use support::{EPOCH, FakeBucket, OTHER_EPOCH, mac_key, sha256_hex};
use tokio_util::sync::CancellationToken;

const NOW: u64 = 1_700_000_000_000;
const CHUNK_SIZE: u64 = 4 << 20;
const KEY: &str = "s3drive/data/file.bin";
const CONTENT: &[u8] = b"hello restore";

fn token() -> CancellationToken {
    CancellationToken::new()
}

fn chunk_id_hex() -> String {
    sha256_hex(CONTENT)
}

fn digest32() -> Digest32 {
    digest32_of(CONTENT)
}

fn manifest(generation: u64, parent: Option<u64>) -> (Vec<u8>, String) {
    manifest_for(CONTENT, generation, parent)
}

fn digest32_of(content: &[u8]) -> Digest32 {
    use sha2::{Digest as _, Sha256};
    let digest: [u8; 32] = Sha256::digest(content).into();
    Digest32::sha256(digest)
}

fn manifest_chunk_of(content: &[u8]) -> ManifestChunk {
    use sha2::{Digest as _, Sha256};
    let digest: [u8; 32] = Sha256::digest(content).into();
    ManifestChunk {
        index: 0,
        id: ChunkId::parse(&sha256_hex(content)).unwrap(),
        size: content.len() as u32,
        checksum: Digest32::sha256(digest),
        encoding: ChunkEncoding::Raw,
        blocks_digest: blocks_digest_anchor(&[digest]),
    }
}

fn manifest_for(content: &[u8], generation: u64, parent: Option<u64>) -> (Vec<u8>, String) {
    let manifest = Manifest {
        format: 1,
        file_ref: FileRef::of_key(KEY),
        generation,
        parent_generation: parent,
        size: content.len() as u64,
        chunk_size: CHUNK_SIZE,
        block_size: BLOCK_SIZE,
        chunks: vec![manifest_chunk_of(content)],
        created_at_ms: NOW as i64,
        enc: None,
    };
    let bytes = manifest.encode(1 << 20).unwrap();
    let sha = sha256_hex(&bytes);
    (bytes, sha)
}

struct Source {
    bucket: Arc<FakeBucket>,
    plane: s3drive_transaction::ChunkControlPlane,
    catalog: PoolCatalog,
    sha1: String,
    etag1: String,
}

async fn source() -> Source {
    let bucket = FakeBucket::new();
    let plane =
        s3drive_transaction::ChunkControlPlane::new(bucket.clone(), ".s3drive", EPOCH, mac_key())
            .unwrap();
    let mut catalog = PoolCatalog::open_in_memory(PoolMeta::new("restore-pool"), NOW).unwrap();
    catalog
        .write_immediate(|tx| {
            tx.execute(
                "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode, weight,
                        capacity_limit, failure_domain, health, lifecycle, health_at_ms,
                        added_at_ms, detached_at_ms)
                 VALUES ('m1','fake','http://m1','us','b1','','managed',1,NULL,'d1','healthy',
                         'active',NULL,?1,NULL)",
                rusqlite::params![NOW as i64],
            )?;
            Ok::<(), TxnError>(())
        })
        .unwrap();
    {
        let core = Checksum::from_digest(ChecksumAlgorithm::Sha256, &digest32().bytes).unwrap();
        let checksum = CatalogChecksum::from_core(&core);
        let chunk_id = CatalogChunkId::parse(&chunk_id_hex()).unwrap();
        let new = NewChunk::new(
            chunk_id.clone(),
            CONTENT.len() as u64,
            checksum.clone(),
            CatalogEncoding::Raw,
            1,
            digest32().bytes.to_vec(),
            NOW,
        )
        .with_ready(true);
        catalog
            .write_immediate(|tx| {
                s3drive_catalog::pool::chunk_insert(tx, new)?;
                piece_upsert(
                    tx,
                    NewPiece {
                        chunk_id: chunk_id.clone(),
                        piece_index: 0,
                        role: s3drive_catalog::pool::model::PieceRole::Primary,
                        member_id: "m1".to_owned(),
                        physical_key: s3drive_catalog::pool::model::canonical_piece_key(
                            &chunk_id, None,
                        )
                        .unwrap(),
                        key_digest: s3drive_pool::piece_key_digest(
                            "",
                            "restore-pool",
                            chunk_id.as_str(),
                            None,
                        ),
                        endpoint_fingerprint: s3drive_pool::member_endpoint_fingerprint(
                            "m1",
                            "http://m1",
                            "b1",
                            "",
                        ),
                        checksum,
                        member_etag: Some("\"e1\"".to_owned()),
                        member_size: Some(CONTENT.len() as u64),
                        state: s3drive_catalog::pool::model::PieceState::Present,
                        verified_at_ms: Some(NOW),
                        written_at_ms: NOW,
                    },
                )?;
                Ok::<(), TxnError>(())
            })
            .unwrap();
    }
    let (bytes, sha1) = manifest(1, None);
    let outcome =
        commit_generation(&mut catalog, &plane, 1, "txn-gen1", 0, None, &bytes, &sha1).await;
    Source {
        bucket,
        plane,
        catalog,
        sha1,
        etag1: outcome.head_etag,
    }
}

#[allow(clippy::too_many_arguments)]
async fn commit_generation(
    catalog: &mut PoolCatalog,
    plane: &s3drive_transaction::ChunkControlPlane,
    generation: u64,
    txn_id: &str,
    base: u64,
    prev: Option<Etag>,
    bytes: &[u8],
    sha: &str,
) -> s3drive_transaction::PublishOutcome {
    let start = TxnStart::new(
        TxnKind::Put,
        KEY,
        base,
        CHUNK_SIZE,
        CONTENT.len() as u64,
        NOW,
    )
    .with_id(txn_id);
    let file_ref = FileRef::of_key(KEY);
    let mut record = TxnRecord {
        format: TXN_FORMAT_VERSION,
        id: txn_id.to_owned(),
        kind: TxnKind::Put,
        file_ref: file_ref.clone(),
        file_key: KEY.to_owned(),
        base_generation: base,
        new_generation: generation,
        state: TxnState::Prepare,
        manifest_sha256: None,
        size: CONTENT.len() as u64,
        updated_at_ms: NOW as i64,
    };
    let etag = plane.write_txn(&record, None, token()).await.unwrap();
    catalog.write_immediate(|tx| begin_txn(tx, &start)).unwrap();
    for next in [TxnState::Generate, TxnState::Upload, TxnState::Verify] {
        catalog
            .write_immediate(|tx| advance_txn(tx, txn_id, next, NOW))
            .unwrap();
        if next == TxnState::Verify {
            record.state = next;
            record.updated_at_ms += 1;
            plane
                .write_txn(&record, Some(&etag), token())
                .await
                .unwrap();
        }
    }
    plane
        .put_manifest(bytes, &file_ref, generation, token())
        .await
        .unwrap();
    let req = PublishRequest {
        txn_id,
        file_key: KEY,
        file_ref: &file_ref,
        base_generation: base,
        prev_head_etag: prev.as_ref(),
        manifest_bytes: bytes,
        now_ms: NOW,
    };
    let outcome = publish(catalog, plane, &req, token()).await.unwrap();
    assert_eq!(outcome.manifest_sha256, sha);
    outcome
}

fn etag(text: &str) -> Etag {
    Etag::new(text).unwrap()
}

async fn snapshot_at(src: &mut Source, seq: u64) -> Vec<u8> {
    let body = catalog_snapshot_body(&src.catalog).unwrap();
    src.plane
        .write_catalog_snapshot(seq, &body, token())
        .await
        .unwrap();
    body
}

fn target(dir: &s3drive_testkit::TestDir) -> std::path::PathBuf {
    dir.join("pools").join("restore-pool").join("catalog.db")
}

#[tokio::test]
async fn restore_from_snapshot_and_journal_replays_and_verifies() {
    let dir = s3drive_testkit::TestDir::new("restore-happy");
    let path = target(&dir);
    let mut src = source().await;
    // a file snapshot row pinned to generation 1 travels in the body
    let snap_id = new_snapshot_id();
    {
        let plane = &src.plane;
        let sha1 = src.sha1.clone();
        src.catalog
            .write_immediate(|tx| -> Result<(), TxnError> {
                create_snapshot(
                    tx,
                    NewSnapshot {
                        id: snap_id.clone(),
                        name: Some("before-gen2".to_owned()),
                        record_key: plane.snapshot_key(&snap_id)?,
                    },
                    NOW,
                )?;
                snapshot_add_ref(
                    tx,
                    &snap_id,
                    NewSnapshotRef {
                        file_key: KEY.to_owned(),
                        generation: 1,
                        manifest_sha256: sha1.clone(),
                    },
                )?;
                Ok(())
            })
            .unwrap();
    }
    snapshot_at(&mut src, 1).await;
    // generation 2 lands above the snapshot watermark: journal record seq 2
    let (bytes2, sha2) = manifest(2, Some(1));
    commit_generation(
        &mut src.catalog,
        &src.plane,
        2,
        "txn-gen2",
        1,
        Some(etag(&src.etag1)),
        &bytes2,
        &sha2,
    )
    .await;

    let opts = RestoreOptions::new("restore-pool", NOW);
    let report = restore(&path, &src.plane, &opts, token()).await.unwrap();
    assert_eq!(report.snapshot_seq, 1);
    assert_eq!(report.journal_records, 1);
    assert_eq!(report.members, 1);
    assert_eq!(report.chunks, 1);
    assert_eq!(report.pieces, 1);
    assert_eq!(report.files, 1);
    assert_eq!(report.generations, 2, "body gen1 + replayed gen2");
    assert_eq!(report.refs, 2);
    assert_eq!(report.snapshots, 1);
    assert_eq!(report.snapshot_refs, 1);
    assert!(!report.dry_run);
    assert!(!report.forced);

    let restored = PoolCatalog::open(&path, PoolMeta::new("restore-pool"), NOW + 10).unwrap();
    assert_eq!(restored.epoch(), EPOCH);
    assert_eq!(restored.seq().unwrap(), 2);
    let file = restored
        .read(|conn| s3drive_catalog::pool::file_get(conn, KEY))
        .unwrap()
        .unwrap();
    assert_eq!(file.generation, 2);
    assert_eq!(file.manifest_sha256.as_deref(), Some(sha2.as_str()));
    let refs = restored
        .read(|conn| s3drive_catalog::pool::refs_of_generation(conn, KEY, 2))
        .unwrap();
    assert_eq!(refs.len(), 1);
    assert_eq!(refs[0].chunk_id.to_string(), chunk_id_hex());
    let chunk_id = CatalogChunkId::parse(&chunk_id_hex()).unwrap();
    let pieces = restored
        .read(|conn| s3drive_catalog::pool::pieces_of_chunk(conn, &chunk_id))
        .unwrap();
    assert_eq!(pieces.len(), 1);
    let indexed: i64 = restored
        .read_with(|conn| {
            Ok::<_, TxnError>(conn.query_row(
                "SELECT indexed_used FROM capacity WHERE member_id = 'm1'",
                [],
                |row| row.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(indexed, CONTENT.len() as i64);
}

#[tokio::test]
async fn dry_run_writes_nothing_and_target_exists_needs_force() {
    let dir = s3drive_testkit::TestDir::new("restore-dry");
    let path = target(&dir);
    let mut src = source().await;
    snapshot_at(&mut src, 1).await;

    let report = restore(
        &path,
        &src.plane,
        &RestoreOptions::new("restore-pool", NOW).dry_run(),
        token(),
    )
    .await
    .unwrap();
    assert!(report.dry_run);
    assert_eq!(report.files, 1);
    assert_eq!(report.snapshot_seq, 1);
    assert!(!path.exists(), "dry-run must not create the target");
    let leftovers: Vec<_> = std::fs::read_dir(path.parent().unwrap())
        .map(|entries| entries.flatten().map(|e| e.file_name()).collect())
        .unwrap_or_default();
    assert!(leftovers.is_empty(), "dry-run left files: {leftovers:?}");

    restore(
        &path,
        &src.plane,
        &RestoreOptions::new("restore-pool", NOW),
        token(),
    )
    .await
    .unwrap();
    assert!(path.exists());

    let error = restore(
        &path,
        &src.plane,
        &RestoreOptions::new("restore-pool", NOW),
        token(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, TxnError::TargetExists { .. }),
        "got {error:?}"
    );
}

#[tokio::test]
async fn force_backs_up_and_replaces_idempotently() {
    let dir = s3drive_testkit::TestDir::new("restore-force");
    let path = target(&dir);
    let mut src = source().await;
    snapshot_at(&mut src, 1).await;

    restore(
        &path,
        &src.plane,
        &RestoreOptions::new("restore-pool", NOW),
        token(),
    )
    .await
    .unwrap();
    let first = std::fs::read(&path).unwrap();
    assert!(!first.is_empty());

    let report = restore(
        &path,
        &src.plane,
        &RestoreOptions::new("restore-pool", NOW).force(),
        token(),
    )
    .await
    .unwrap();
    assert!(report.forced);
    let backup = report.backup.clone().expect("backup path reported");
    assert!(backup.exists(), "old catalog kept as .bak");
    assert_eq!(
        backup.file_name().unwrap().to_str().unwrap(),
        "catalog.db.bak"
    );
    let backed_up = PoolCatalog::open(&backup, PoolMeta::new("restore-pool"), NOW + 1).unwrap();
    assert_eq!(backed_up.seq().unwrap(), 1);
    drop(backed_up);
    assert!(std::fs::metadata(&path).unwrap().len() > 0);

    // a third force pass replaces the .bak again and still restores the same
    let again = restore(
        &path,
        &src.plane,
        &RestoreOptions::new("restore-pool", NOW).force(),
        token(),
    )
    .await
    .unwrap();
    assert!(again.forced);
    assert_eq!(again.files, 1);
    let restored = PoolCatalog::open(&path, PoolMeta::new("restore-pool"), NOW + 2).unwrap();
    assert_eq!(restored.seq().unwrap(), 1);
}

#[tokio::test]
async fn expected_epoch_and_foreign_epoch_are_refused() {
    let dir = s3drive_testkit::TestDir::new("restore-epoch");
    let path = target(&dir);
    let mut src = source().await;
    snapshot_at(&mut src, 1).await;

    let error = restore(
        &path,
        &src.plane,
        &RestoreOptions::new("restore-pool", NOW).with_expected_epoch(OTHER_EPOCH),
        token(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, TxnError::Control(ControlError::StaleEpoch { .. })),
        "got {error:?}"
    );
    assert!(!path.exists());

    let other_plane = s3drive_transaction::ChunkControlPlane::new(
        src.bucket.clone(),
        ".s3drive",
        OTHER_EPOCH,
        mac_key(),
    )
    .unwrap();
    let error = restore(
        &path,
        &other_plane,
        &RestoreOptions::new("restore-pool", NOW),
        token(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, TxnError::Control(ControlError::StaleEpoch { .. })),
        "got {error:?}"
    );
    assert!(!path.exists());
}

#[tokio::test]
async fn missing_snapshot_and_legacy_snapshot_are_refused() {
    let dir = s3drive_testkit::TestDir::new("restore-legacy");
    let path = target(&dir);
    let bucket = FakeBucket::new();
    let plane =
        s3drive_transaction::ChunkControlPlane::new(bucket.clone(), ".s3drive", EPOCH, mac_key())
            .unwrap();
    let opts = RestoreOptions::new("restore-pool", NOW);

    let error = restore(&path, &plane, &opts, token()).await.unwrap_err();
    assert!(
        matches!(error, TxnError::NoCatalogSnapshot),
        "got {error:?}"
    );

    bucket.put_external(".s3drive/snapshot.json", b"{\"format_version\":1}");
    let error = restore(&path, &plane, &opts, token()).await.unwrap_err();
    assert!(
        matches!(
            error,
            TxnError::Control(ControlError::LegacySnapshotUnsupported)
        ),
        "got {error:?}"
    );
    assert!(!path.exists());
}

#[tokio::test]
async fn snapshot_disagrees_on_pieces_refs_manifest_and_ahead_head() {
    let dir = s3drive_testkit::TestDir::new("restore-disagree");
    let path = target(&dir);
    let mut src = source().await;
    let body = snapshot_at(&mut src, 1).await;

    // 1. the body loses its pieces: the referenced chunk has none
    let mut value: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let good = value.clone();
    value["pieces"] = serde_json::Value::Array(Vec::new());
    let modified = serde_json::to_vec(&value).unwrap();
    src.plane
        .write_catalog_snapshot(1, &modified, token())
        .await
        .unwrap();
    let error = restore(
        &path,
        &src.plane,
        &RestoreOptions::new("restore-pool", NOW),
        token(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, TxnError::SnapshotDisagrees { .. }),
        "pieces missing: {error:?}"
    );
    assert!(!path.exists());

    // 2. a ref size disagrees with the manifest
    let mut value = good.clone();
    value["refs"][0]["size"] = serde_json::Value::from(999);
    let modified = serde_json::to_vec(&value).unwrap();
    src.plane
        .write_catalog_snapshot(1, &modified, token())
        .await
        .unwrap();
    let error = restore(
        &path,
        &src.plane,
        &RestoreOptions::new("restore-pool", NOW),
        token(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, TxnError::SnapshotDisagrees { .. }),
        "ref mismatch: {error:?}"
    );

    // 3. the manifest bytes no longer hash to the generation's sha
    src.plane
        .write_catalog_snapshot(1, &body, token())
        .await
        .unwrap();
    let manifest_key = src.plane.manifest_key(&FileRef::of_key(KEY), 1);
    src.bucket.tamper(&manifest_key, |bytes| {
        let mut bytes = bytes.to_vec();
        let last = bytes.len() - 1;
        bytes[last] ^= 0x01;
        bytes
    });
    let error = restore(
        &path,
        &src.plane,
        &RestoreOptions::new("restore-pool", NOW),
        token(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, TxnError::SnapshotDisagrees { .. }),
        "manifest tampered: {error:?}"
    );
    assert!(!path.exists());

    // 4. an old snapshot (generation 1) with the journal tail removed and the
    //    head already at generation 2 is refused: the head is ahead
    let mut src2 = source().await;
    let body1 = snapshot_at(&mut src2, 1).await;
    let _ = body1;
    let (bytes2, sha2) = manifest(2, Some(1));
    let outcome2 = commit_generation(
        &mut src2.catalog,
        &src2.plane,
        2,
        "txn-gen2",
        1,
        Some(etag(&src2.etag1)),
        &bytes2,
        &sha2,
    )
    .await;
    assert_eq!(outcome2.generation, 2);
    src2.bucket.remove(&src2.plane.journal_record_key(2));
    let error = restore(
        &path,
        &src2.plane,
        &RestoreOptions::new("restore-pool", NOW),
        token(),
    )
    .await
    .unwrap_err();
    match error {
        TxnError::SnapshotDisagrees { what, detail } => {
            assert_eq!(what, "heads", "{detail}");
        }
        other => panic!("expected SnapshotDisagrees, got {other:?}"),
    }
    assert!(!path.exists());
}

#[tokio::test]
async fn chain_gap_right_above_watermark_is_refused() {
    let dir = s3drive_testkit::TestDir::new("restore-gap");
    let path = target(&dir);
    let mut src = source().await;
    snapshot_at(&mut src, 1).await;
    // journal records 1 (publish) .. then two more above watermark: seq 2, 3
    src.plane
        .append_journal(
            s3drive_transaction::JournalKind::FileCommit,
            b"{\"format\":1}",
            token(),
        )
        .await
        .unwrap();
    src.plane
        .append_journal(
            s3drive_transaction::JournalKind::FileCommit,
            b"{\"format\":1}",
            token(),
        )
        .await
        .unwrap();
    // remove the record right above the snapshot watermark (seq 2)
    assert!(src.bucket.remove(&src.plane.journal_record_key(2)));

    let direct = src.plane.journal_since(1, token()).await.unwrap_err();
    assert!(
        matches!(direct, ControlError::ChainBroken { seq: 3 }),
        "journal_since: {direct:?}"
    );
    let reading = src.plane.read_for_restore(token()).await.unwrap_err();
    assert!(
        matches!(reading, ControlError::ChainBroken { seq: 3 }),
        "read_for_restore: {reading:?}"
    );
    let error = restore(
        &path,
        &src.plane,
        &RestoreOptions::new("restore-pool", NOW),
        token(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            error,
            TxnError::Control(ControlError::ChainBroken { seq: 3 })
        ),
        "restore: {error:?}"
    );
    assert!(!path.exists());
}

#[tokio::test]
async fn head_manifest_key_and_create_new_generation_invariants() {
    let src = source().await;
    // m1: a head whose manifest_key is not derived from file_ref + generation
    let file_ref = FileRef::of_key(KEY);
    let wrong = HeadRecord {
        format: HEAD_FORMAT_VERSION,
        epoch: EPOCH.to_owned(),
        file_ref: file_ref.clone(),
        generation: 1,
        manifest_key: src.plane.manifest_key(&file_ref, 7),
        manifest_sha256: src.sha1.clone(),
        size: CONTENT.len() as u64,
        chunk_size: CHUNK_SIZE,
        deleted: false,
        committed_at_ms: NOW as i64,
    };
    let key = src.plane.head_key(&file_ref);
    src.bucket.put_external(&key, &wrong.to_json().unwrap());
    let error = src.plane.read_head(&file_ref, token()).await.unwrap_err();
    assert!(
        matches!(error, ControlError::Corrupt { .. }),
        "got {error:?}"
    );

    // m2: CreateNew (no prev etag) with generation > 1 is refused
    src.bucket.remove(&key);
    let record = HeadRecord {
        format: HEAD_FORMAT_VERSION,
        epoch: EPOCH.to_owned(),
        file_ref: file_ref.clone(),
        generation: 2,
        manifest_key: src.plane.manifest_key(&file_ref, 2),
        manifest_sha256: src.sha1.clone(),
        size: CONTENT.len() as u64,
        chunk_size: CHUNK_SIZE,
        deleted: false,
        committed_at_ms: NOW as i64,
    };
    let error = src
        .plane
        .publish_head(&record, None, token())
        .await
        .unwrap_err();
    assert!(
        matches!(error, ControlError::PreconditionFailed { .. }),
        "got {error:?}"
    );
}

#[tokio::test]
async fn restore_accepts_generations_whose_dead_refs_gc_pruned() {
    const REPLACEMENT: &[u8] = b"hello replace";
    assert_eq!(REPLACEMENT.len(), CONTENT.len());
    let dir = s3drive_testkit::TestDir::new("restore-gc-pruned");
    let path = target(&dir);
    let mut src = source().await;

    // the replacement chunk of generation 2, with its piece on m1
    let new_id = CatalogChunkId::parse(&sha256_hex(REPLACEMENT)).unwrap();
    {
        let core =
            Checksum::from_digest(ChecksumAlgorithm::Sha256, &digest32_of(REPLACEMENT).bytes)
                .unwrap();
        let checksum = CatalogChecksum::from_core(&core);
        let new = NewChunk::new(
            new_id.clone(),
            REPLACEMENT.len() as u64,
            checksum.clone(),
            CatalogEncoding::Raw,
            1,
            digest32_of(REPLACEMENT).bytes.to_vec(),
            NOW,
        )
        .with_ready(true);
        src.catalog
            .write_immediate(|tx| -> Result<(), TxnError> {
                s3drive_catalog::pool::chunk_insert(tx, new)?;
                piece_upsert(
                    tx,
                    NewPiece {
                        chunk_id: new_id.clone(),
                        piece_index: 0,
                        role: s3drive_catalog::pool::model::PieceRole::Primary,
                        member_id: "m1".to_owned(),
                        physical_key: s3drive_catalog::pool::model::canonical_piece_key(
                            &new_id, None,
                        )
                        .unwrap(),
                        key_digest: s3drive_pool::piece_key_digest(
                            "",
                            "restore-pool",
                            new_id.as_str(),
                            None,
                        ),
                        endpoint_fingerprint: s3drive_pool::member_endpoint_fingerprint(
                            "m1",
                            "http://m1",
                            "b1",
                            "",
                        ),
                        checksum,
                        member_etag: Some("\"e2\"".to_owned()),
                        member_size: Some(REPLACEMENT.len() as u64),
                        state: s3drive_catalog::pool::model::PieceState::Present,
                        verified_at_ms: Some(NOW),
                        written_at_ms: NOW,
                    },
                )?;
                Ok(())
            })
            .unwrap();
    }
    let (bytes2, sha2) = manifest_for(REPLACEMENT, 2, Some(1));
    commit_generation(
        &mut src.catalog,
        &src.plane,
        2,
        "txn-gen2",
        1,
        Some(etag(&src.etag1)),
        &bytes2,
        &sha2,
    )
    .await;

    // GC pruned generation 1's dead ref and removed the old chunk (its piece
    // cascades); the generation row and manifest stay, exactly as sweep leaves it
    let old_id = CatalogChunkId::parse(&chunk_id_hex()).unwrap();
    src.catalog
        .write_immediate(|tx| -> Result<(), TxnError> {
            tx.execute(
                "DELETE FROM chunk_refs WHERE chunk_id = ?1",
                rusqlite::params![old_id.as_str()],
            )?;
            tx.execute(
                "DELETE FROM chunks WHERE id = ?1",
                rusqlite::params![old_id.as_str()],
            )?;
            Ok(())
        })
        .unwrap();

    // the snapshot body validates and the restore cross-checks accept the pruned
    // old generation while the live one stays complete
    snapshot_at(&mut src, 2).await;
    let report = restore(
        &path,
        &src.plane,
        &RestoreOptions::new("restore-pool", NOW),
        token(),
    )
    .await
    .unwrap();
    assert_eq!(report.generations, 2);
    assert_eq!(report.refs, 1);
    assert_eq!(report.chunks, 1);
    assert_eq!(report.pieces, 1);

    let restored = PoolCatalog::open(&path, PoolMeta::new("restore-pool"), NOW + 10).unwrap();
    assert!(
        restored
            .read(|conn| s3drive_catalog::pool::refs_of_generation(conn, KEY, 1))
            .unwrap()
            .is_empty(),
        "the pruned old generation stays empty after restore"
    );
    let live = restored
        .read(|conn| s3drive_catalog::pool::refs_of_generation(conn, KEY, 2))
        .unwrap();
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].chunk_id, new_id);
    assert!(
        restored
            .read(|conn| s3drive_catalog::pool::generation_get(conn, KEY, 1))
            .unwrap()
            .is_some(),
        "the old generation row survives"
    );
}

#[tokio::test]
async fn restore_catalog_entry_point_derives_pool_name_from_parent() {
    let dir = s3drive_testkit::TestDir::new("restore-entry");
    let path = target(&dir);
    let mut src = source().await;
    snapshot_at(&mut src, 1).await;

    let report = restore_catalog(&path, &src.plane, Some(EPOCH), false, token())
        .await
        .unwrap();
    assert_eq!(report.files, 1);
    assert!(report.target.ends_with("catalog.db"));
    assert!(path.exists());
    let restored = PoolCatalog::open(&path, PoolMeta::new("restore-pool"), NOW + 1).unwrap();
    assert_eq!(restored.epoch(), EPOCH);
    assert_eq!(restored.seq().unwrap(), 1);
}
