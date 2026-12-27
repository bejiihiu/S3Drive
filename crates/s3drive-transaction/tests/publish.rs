//! T20: the publish protocol over a real in-memory pool catalog and the
//! in-memory conditional bucket: manifest CreateNew/adopt/collision, head
//! CreateNew/If-Match/foreign/stale/lost-answer, one local catalog transaction
//! for generation + txn complete, conflict/abort semantics, replay, journal
//! and cancellation.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::sync::Arc;

use s3drive_catalog::pool::model::Checksum as CatalogChecksum;
use s3drive_catalog::pool::{
    ChunkEncoding as CatalogEncoding, ChunkId as CatalogChunkId, NewChunk, PoolCatalog, PoolMeta,
    TxnState as CatalogTxnState, chunk_insert, file_get, generation_get, refs_of_generation,
};
use s3drive_core::{Checksum, ChecksumAlgorithm, Etag};
use s3drive_manifest::{
    BLOCK_SIZE, ChunkEncoding, ChunkId, Digest32, FileRef, HEAD_FORMAT_VERSION, HeadRecord,
    Manifest, ManifestChunk, blocks_digest_anchor,
};
use s3drive_storage::StorageError;
use s3drive_transaction::{
    FILE_COMMIT_PAYLOAD_FORMAT, FileCommitPayload, JournalKind, JournalSync, PublishOutcome,
    PublishRequest, TXN_FORMAT_VERSION, TxnError, TxnKind, TxnRecord, TxnState, advance_txn,
    begin_txn, publish, txn_get, txn_state,
};
use support::{EPOCH, FakeBucket, mac_key, sha256_hex};
use tokio_util::sync::CancellationToken;

const NOW: u64 = 1_700_000_000_000;
const CHUNK_SIZE: u64 = 4 << 20;

fn token() -> CancellationToken {
    CancellationToken::new()
}

fn key() -> &'static str {
    "s3drive/data/file.bin"
}

fn other_key() -> &'static str {
    "s3drive/data/other.bin"
}

struct World {
    bucket: Arc<FakeBucket>,
    plane: s3drive_transaction::ChunkControlPlane,
    catalog: PoolCatalog,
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
        let catalog = PoolCatalog::open_in_memory(PoolMeta::new("publish-pool"), NOW).unwrap();
        Self {
            bucket,
            plane,
            catalog,
        }
    }

    fn seq(&self) -> u64 {
        self.catalog.pool_state().unwrap().seq
    }

    fn txn_row(&self, id: &str) -> s3drive_catalog::pool::model::ChunkTxnRow {
        self.catalog
            .read_with(|conn| txn_get(conn, id))
            .unwrap()
            .unwrap()
    }

    fn txn_state(&self, id: &str) -> Option<TxnState> {
        self.catalog.read_with(|conn| txn_state(conn, id)).unwrap()
    }

    /// Open a transaction at PREPARE: catalog row through verify, control
    /// record `CreateNew` at prepare (optionally advanced to verify, like a
    /// caller that keeps the control record in step).
    async fn prepare(&mut self, file_key: &str, base: u64, control_at_verify: bool) -> Prepared {
        let start =
            s3drive_transaction::TxnStart::new(TxnKind::Put, file_key, base, CHUNK_SIZE, 0, NOW);
        let id = start.id.clone();
        let mut record = TxnRecord {
            format: TXN_FORMAT_VERSION,
            id: id.clone(),
            kind: TxnKind::Put,
            file_ref: start.file_ref.clone(),
            file_key: file_key.to_owned(),
            base_generation: base,
            new_generation: base + 1,
            state: TxnState::Prepare,
            manifest_sha256: None,
            size: 0,
            updated_at_ms: NOW as i64,
        };
        let etag = self.plane.write_txn(&record, None, token()).await.unwrap();
        self.catalog
            .write_immediate(|tx| begin_txn(tx, &start))
            .unwrap();
        for next in [TxnState::Generate, TxnState::Upload, TxnState::Verify] {
            self.catalog
                .write_immediate(|tx| advance_txn(tx, &id, next, NOW))
                .unwrap();
        }
        if control_at_verify {
            record.state = TxnState::Verify;
            record.updated_at_ms = NOW as i64 + 1;
            let _ = self
                .plane
                .write_txn(&record, Some(&etag), token())
                .await
                .unwrap();
        }
        Prepared {
            id,
            file_ref: start.file_ref,
        }
    }

    async fn control_record(&self, id: &str) -> (TxnRecord, Etag) {
        self.plane
            .read_txn(id, token())
            .await
            .unwrap()
            .expect("control transaction record exists")
    }

    async fn advance_control(&self, id: &str, next: TxnState) {
        let (mut record, etag) = self.control_record(id).await;
        record.state = next;
        record.updated_at_ms += 1;
        self.plane
            .write_txn(&record, Some(&etag), token())
            .await
            .unwrap();
    }

    fn insert_chunk(&mut self, content: &[u8], id_hex: &str) -> (ChunkId, Digest32, Digest32) {
        let digest: [u8; 32] = {
            use sha2::{Digest as _, Sha256};
            Sha256::digest(content).into()
        };
        let chunk_id = ChunkId::parse(id_hex).unwrap();
        let checksum = Digest32::sha256(digest);
        let anchor = blocks_digest_anchor(&[digest]);
        let core = Checksum::from_digest(ChecksumAlgorithm::Sha256, &digest).unwrap();
        let new = NewChunk::new(
            CatalogChunkId::parse(id_hex).unwrap(),
            content.len() as u64,
            CatalogChecksum::from_core(&core),
            CatalogEncoding::Raw,
            1,
            digest.to_vec(),
            NOW,
        )
        .with_ready(true);
        self.catalog
            .write_immediate(|tx| chunk_insert(tx, new))
            .unwrap();
        (chunk_id, checksum, anchor)
    }
}

struct Prepared {
    id: String,
    file_ref: FileRef,
}

/// A zero-byte manifest for generation `generation` (the parent is the base
/// when there is one).
fn empty_manifest(
    file_ref: &FileRef,
    generation: u64,
    parent: Option<u64>,
    created_at_ms: i64,
) -> Manifest {
    Manifest {
        format: 1,
        file_ref: file_ref.clone(),
        generation,
        parent_generation: parent,
        size: 0,
        chunk_size: CHUNK_SIZE,
        block_size: BLOCK_SIZE,
        chunks: Vec::new(),
        created_at_ms,
        enc: None,
    }
}

fn encode(manifest: &Manifest) -> (Vec<u8>, String) {
    let bytes = manifest.encode(1 << 20).unwrap();
    let sha = sha256_hex(&bytes);
    (bytes, sha)
}

fn req<'a>(
    txn_id: &'a str,
    key: &'a str,
    file_ref: &'a FileRef,
    base: u64,
    prev: Option<&'a Etag>,
    bytes: &'a [u8],
    now_ms: u64,
) -> PublishRequest<'a> {
    PublishRequest {
        txn_id,
        file_key: key,
        file_ref,
        base_generation: base,
        prev_head_etag: prev,
        manifest_bytes: bytes,
        now_ms,
    }
}

fn etag(text: &str) -> Etag {
    Etag::new(text).unwrap()
}

async fn publish_first(world: &mut World, key: &str, now_ms: u64) -> PublishOutcome {
    let prepared = world.prepare(key, 0, true).await;
    let manifest = empty_manifest(&prepared.file_ref, 1, None, NOW as i64);
    let (bytes, _) = encode(&manifest);
    publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            key,
            &prepared.file_ref,
            0,
            None,
            &bytes,
            now_ms,
        ),
        token(),
    )
    .await
    .unwrap()
}

/// `publish` decodes the manifest under the control plane's own cap, not a
/// constant: a manifest one byte over the plane's limit is refused before
/// anything is written, and the same manifest at the limit is accepted.
#[tokio::test]
async fn publish_uses_the_planes_manifest_cap() {
    let mut world = World::new();
    let prepared = world.prepare(key(), 0, true).await;
    let manifest = empty_manifest(&prepared.file_ref, 1, None, NOW as i64);
    let (bytes, _) = encode(&manifest);
    let bucket = world.bucket.clone();
    let plane = move |cap: usize| {
        s3drive_transaction::ChunkControlPlane::new(bucket.clone(), ".s3drive", EPOCH, mac_key())
            .unwrap()
            .with_max_manifest_bytes(cap)
    };

    let over = plane(bytes.len() - 1);
    let error = publish(
        &mut world.catalog,
        &over,
        &req(
            &prepared.id,
            key(),
            &prepared.file_ref,
            0,
            None,
            &bytes,
            NOW + 5,
        ),
        token(),
    )
    .await
    .unwrap_err();
    match error {
        TxnError::Manifest(s3drive_manifest::ManifestError::TooLarge {
            bytes: offered,
            limit,
        }) => {
            assert_eq!(offered, bytes.len());
            assert_eq!(limit, bytes.len() - 1);
        }
        other => panic!("expected Manifest TooLarge under the plane's cap, got {other:?}"),
    }
    assert_eq!(world.txn_state(&prepared.id), Some(TxnState::Aborted));
    assert_eq!(world.seq(), 0, "a refused manifest publishes nothing");

    let prepared = world.prepare(other_key(), 0, true).await;
    let manifest = empty_manifest(&prepared.file_ref, 1, None, NOW as i64);
    let (bytes, _) = encode(&manifest);
    let at_limit = plane(bytes.len());
    let outcome = publish(
        &mut world.catalog,
        &at_limit,
        &req(
            &prepared.id,
            other_key(),
            &prepared.file_ref,
            0,
            None,
            &bytes,
            NOW + 5,
        ),
        token(),
    )
    .await
    .unwrap();
    assert_eq!(outcome.generation, 1);
}

// ---------------------------------------------------------------------------

#[tokio::test]
async fn first_generation_publishes_manifest_head_catalog_and_journal() {
    let mut world = World::new();
    let prepared = world.prepare(key(), 0, true).await;
    let manifest = empty_manifest(&prepared.file_ref, 1, None, NOW as i64);
    let (bytes, sha) = encode(&manifest);

    let outcome = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            key(),
            &prepared.file_ref,
            0,
            None,
            &bytes,
            NOW + 5,
        ),
        token(),
    )
    .await
    .unwrap();

    let manifest_key = world.plane.manifest_key(&prepared.file_ref, 1);
    assert_eq!(outcome.file_key, key());
    assert_eq!(outcome.generation, 1);
    assert_eq!(outcome.revision, format!("c1-{}", &sha[..16]));
    assert_eq!(outcome.manifest_key, manifest_key);
    assert_eq!(outcome.manifest_sha256, sha);
    assert!(!outcome.head_etag.is_empty());
    assert_eq!(outcome.seq, 1);
    assert!(!outcome.replayed);
    assert_eq!(outcome.journal, JournalSync::Appended);

    // the manifest object is exactly the bytes we sent
    assert_eq!(
        world.bucket.object(&manifest_key).unwrap().as_ref(),
        bytes.as_slice()
    );

    // head record: strict parse, generation 1, our sha, our etag
    let head_key = world.plane.head_key(&prepared.file_ref);
    let (head, head_etag) = world
        .plane
        .read_head(&prepared.file_ref, token())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(head.generation, 1);
    assert_eq!(head.manifest_sha256, sha);
    assert_eq!(head.manifest_key, manifest_key);
    assert_eq!(head.size, 0);
    assert!(!head.deleted);
    assert_eq!(head_etag.as_str(), outcome.head_etag);
    // the head was created new (no previous object under the key)
    assert!(world.bucket.object(&head_key).is_some());

    // catalog: file row, generation row, txn complete, seq bumped once
    world
        .catalog
        .read(|conn| {
            let file = file_get(conn, key()).unwrap().unwrap();
            assert_eq!(file.generation, 1);
            assert_eq!(file.manifest_sha256.as_deref(), Some(sha.as_str()));
            assert_eq!(file.head_etag.as_deref(), Some(outcome.head_etag.as_str()));
            assert!(!file.is_deleted());
            assert!(generation_get(conn, key(), 1).unwrap().is_some());
            assert!(refs_of_generation(conn, key(), 1).unwrap().is_empty());
            Ok::<_, s3drive_catalog::pool::CatalogError>(())
        })
        .unwrap();
    let row = world.txn_row(&prepared.id);
    assert_eq!(row.state, CatalogTxnState::Complete);
    assert_eq!(row.manifest_sha256.as_deref(), Some(sha.as_str()));
    assert_eq!(row.manifest_key.as_deref(), Some(manifest_key.as_str()));
    assert_eq!(
        row.control_etag.as_deref(),
        Some(outcome.head_etag.as_str())
    );
    assert_eq!(world.seq(), 1);

    // control transaction record settled to complete
    let (control, _) = world.control_record(&prepared.id).await;
    assert_eq!(control.state, TxnState::Complete);
    assert_eq!(control.manifest_sha256.as_deref(), Some(sha.as_str()));

    // journal: one file-commit record at seq 1, verified MAC, payload roundtrip
    let record = world
        .plane
        .read_journal_record(1, token())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.kind, JournalKind::FileCommit);
    assert_eq!(record.seq, 1);
    let payload = FileCommitPayload::from_json(&record.payload).unwrap();
    assert_eq!(payload.format, FILE_COMMIT_PAYLOAD_FORMAT);
    assert_eq!(payload.file_key, key());
    assert_eq!(payload.file_ref, prepared.file_ref.as_str());
    assert_eq!(payload.generation, 1);
    assert_eq!(payload.parent_generation, None);
    assert_eq!(payload.manifest_key, manifest_key);
    assert_eq!(payload.manifest_sha256, sha);
    assert_eq!(payload.size, 0);
    assert_eq!(payload.chunk_size, CHUNK_SIZE);
    assert_eq!(payload.committed_at_ms, NOW + 5);
    assert!(world.plane.journal_since(0, token()).await.unwrap().len() == 1);
}

#[tokio::test]
async fn second_generation_uses_if_match_and_parent_generation() {
    let mut world = World::new();
    let first = publish_first(&mut world, key(), NOW).await;
    let first_etag = etag(&first.head_etag);

    let prepared = world.prepare(key(), 1, true).await;
    let manifest = empty_manifest(&prepared.file_ref, 2, Some(1), NOW as i64 + 10);
    assert_ne!(
        manifest,
        empty_manifest(&prepared.file_ref, 1, None, NOW as i64)
    );
    let (bytes, sha) = encode(&manifest);
    let outcome = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            key(),
            &prepared.file_ref,
            1,
            Some(&first_etag),
            &bytes,
            NOW + 20,
        ),
        token(),
    )
    .await
    .unwrap();

    assert_eq!(outcome.generation, 2);
    assert_eq!(outcome.revision, format!("c2-{}", &sha[..16]));
    assert_ne!(
        outcome.revision, first.revision,
        "a new generation is a new revision"
    );
    assert_ne!(outcome.head_etag, first.head_etag);
    assert_eq!(outcome.seq, 2);
    assert_eq!(outcome.journal, JournalSync::Appended);

    let (head, head_etag) = world
        .plane
        .read_head(&prepared.file_ref, token())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(head.generation, 2);
    assert_eq!(head_etag.as_str(), outcome.head_etag);

    world
        .catalog
        .read(|conn| {
            let file = file_get(conn, key()).unwrap().unwrap();
            assert_eq!(file.generation, 2);
            assert_eq!(file.manifest_sha256.as_deref(), Some(sha.as_str()));
            assert!(generation_get(conn, key(), 1).unwrap().is_some());
            let generation = generation_get(conn, key(), 2).unwrap().unwrap();
            assert_eq!(generation.parent_generation, Some(1));
            Ok::<_, s3drive_catalog::pool::CatalogError>(())
        })
        .unwrap();
    assert_eq!(world.seq(), 2);

    // the journal grew by exactly one record chained to the first
    let records = world.plane.journal_since(0, token()).await.unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[1].seq, 2);
    assert_eq!(records[1].prev_mac, records[0].mac);
    let payload = FileCommitPayload::from_json(&records[1].payload).unwrap();
    assert_eq!(payload.generation, 2);
    assert_eq!(payload.parent_generation, Some(1));
}

#[tokio::test]
async fn manifest_collision_aborts_and_applies_nothing() {
    let mut world = World::new();
    let prepared = world.prepare(key(), 0, true).await;
    let manifest = empty_manifest(&prepared.file_ref, 1, None, NOW as i64);
    let (bytes, _) = encode(&manifest);
    let manifest_key = world.plane.manifest_key(&prepared.file_ref, 1);
    // someone else's bytes under our manifest key
    world
        .bucket
        .put_external(&manifest_key, b"not our manifest");

    let error = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            key(),
            &prepared.file_ref,
            0,
            None,
            &bytes,
            NOW,
        ),
        token(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            error,
            TxnError::Control(s3drive_transaction::ControlError::ManifestCollision { .. })
        ),
        "{error:?}"
    );
    assert_eq!(world.txn_state(&prepared.id), Some(TxnState::Aborted));
    let (control, _) = world.control_record(&prepared.id).await;
    assert_eq!(control.state, TxnState::Aborted);
    assert!(
        world
            .plane
            .read_head(&prepared.file_ref, token())
            .await
            .unwrap()
            .is_none()
    );
    world
        .catalog
        .read(|conn| {
            assert!(file_get(conn, key()).unwrap().is_none());
            assert!(generation_get(conn, key(), 1).unwrap().is_none());
            Ok::<_, s3drive_catalog::pool::CatalogError>(())
        })
        .unwrap();
    assert_eq!(world.seq(), 0);
    assert!(
        world
            .plane
            .journal_since(0, token())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn a_stale_base_generation_is_a_conflict_and_touches_nothing() {
    let mut world = World::new();
    let first = publish_first(&mut world, key(), NOW).await;
    let prepared = world.prepare(key(), 0, true).await;
    // same generation number, different bytes -> not a replay
    let manifest = empty_manifest(&prepared.file_ref, 1, None, NOW as i64 + 99);
    let (bytes, _) = encode(&manifest);

    let error = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            key(),
            &prepared.file_ref,
            0,
            None,
            &bytes,
            NOW + 5,
        ),
        token(),
    )
    .await
    .unwrap_err();
    match error {
        TxnError::Conflict {
            file_key,
            base,
            current,
        } => {
            assert_eq!(file_key, key());
            assert_eq!((base, current), (0, 1));
        }
        other => panic!("unexpected {other:?}"),
    }
    assert_eq!(world.txn_state(&prepared.id), Some(TxnState::Aborted));
    let (control, _) = world.control_record(&prepared.id).await;
    assert_eq!(control.state, TxnState::Aborted);
    let (head, _) = world
        .plane
        .read_head(&prepared.file_ref, token())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(head.generation, 1);
    assert_eq!(head.manifest_sha256, first.manifest_sha256);
    assert_eq!(world.seq(), 1);
    world
        .catalog
        .read(|conn| {
            assert_eq!(file_get(conn, key()).unwrap().unwrap().generation, 1);
            assert!(generation_get(conn, key(), 2).unwrap().is_none());
            Ok::<_, s3drive_catalog::pool::CatalogError>(())
        })
        .unwrap();
}

#[tokio::test]
async fn a_stale_prev_head_etag_is_refused_and_nothing_applied() {
    let mut world = World::new();
    let first = publish_first(&mut world, key(), NOW).await;
    let prepared = world.prepare(key(), 1, true).await;
    let manifest = empty_manifest(&prepared.file_ref, 2, Some(1), NOW as i64 + 1);
    let (bytes, _) = encode(&manifest);
    let stale = etag("\"not-the-current-head\"");

    let error = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            key(),
            &prepared.file_ref,
            1,
            Some(&stale),
            &bytes,
            NOW + 5,
        ),
        token(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, TxnError::PreconditionFailed { .. }),
        "{error:?}"
    );
    assert_eq!(world.txn_state(&prepared.id), Some(TxnState::Aborted));
    let (head, _) = world
        .plane
        .read_head(&prepared.file_ref, token())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(head.generation, 1);
    assert_eq!(head.manifest_sha256, first.manifest_sha256);
    assert_eq!(world.seq(), 1);
    world
        .catalog
        .read(|conn| {
            assert!(generation_get(conn, key(), 2).unwrap().is_none());
            Ok::<_, s3drive_catalog::pool::CatalogError>(())
        })
        .unwrap();
}

#[tokio::test]
async fn a_foreign_head_at_the_new_generation_is_a_conflict() {
    let mut world = World::new();
    let first = publish_first(&mut world, key(), NOW).await;
    let first_etag = etag(&first.head_etag);
    let prepared = world.prepare(key(), 1, true).await;

    // another writer published a head at generation 2 with a different manifest
    let foreign = HeadRecord {
        format: HEAD_FORMAT_VERSION,
        epoch: EPOCH.to_owned(),
        file_ref: prepared.file_ref.clone(),
        generation: 2,
        manifest_key: world.plane.manifest_key(&prepared.file_ref, 2),
        manifest_sha256: "cd".repeat(32),
        size: 42,
        chunk_size: CHUNK_SIZE,
        deleted: false,
        committed_at_ms: NOW as i64,
    };
    world
        .plane
        .publish_head(&foreign, Some(&first_etag), token())
        .await
        .unwrap();

    let manifest = empty_manifest(&prepared.file_ref, 2, Some(1), NOW as i64 + 1);
    let (bytes, _) = encode(&manifest);
    let error = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            key(),
            &prepared.file_ref,
            1,
            Some(&first_etag),
            &bytes,
            NOW + 5,
        ),
        token(),
    )
    .await
    .unwrap_err();
    match error {
        TxnError::Conflict { base, current, .. } => assert_eq!((base, current), (1, 2)),
        other => panic!("unexpected {other:?}"),
    }
    assert_eq!(world.txn_state(&prepared.id), Some(TxnState::Aborted));
    let (head, _) = world
        .plane
        .read_head(&prepared.file_ref, token())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        head.manifest_sha256,
        "cd".repeat(32),
        "the foreign head is untouched"
    );
    assert_eq!(world.seq(), 1);
    world
        .catalog
        .read(|conn| {
            assert!(generation_get(conn, key(), 2).unwrap().is_none());
            Ok::<_, s3drive_catalog::pool::CatalogError>(())
        })
        .unwrap();
}

#[tokio::test]
async fn lost_answer_head_is_adopted_and_the_catalog_rolls_forward() {
    let mut world = World::new();
    let prepared = world.prepare(key(), 0, true).await;
    let manifest = empty_manifest(&prepared.file_ref, 1, None, NOW as i64);
    let (bytes, sha) = encode(&manifest);
    let manifest_key = world.plane.manifest_key(&prepared.file_ref, 1);

    // simulate a crash right after the head PUT: manifest written, txn rows at
    // commit, head pointing at our generation, local catalog still at base
    let put_sha = world
        .plane
        .put_manifest(&bytes, &prepared.file_ref, 1, token())
        .await
        .unwrap();
    assert_eq!(put_sha, sha);
    s3drive_transaction::mark_txn_commit_in(
        &mut world.catalog,
        &prepared.id,
        &manifest_key,
        &sha,
        0,
        NOW,
    )
    .unwrap();
    let (mut control, control_etag) = world.control_record(&prepared.id).await;
    control.state = TxnState::Commit;
    control.manifest_sha256 = Some(sha.clone());
    control.updated_at_ms = NOW as i64 + 1;
    world
        .plane
        .write_txn(&control, Some(&control_etag), token())
        .await
        .unwrap();
    let head = HeadRecord {
        format: HEAD_FORMAT_VERSION,
        epoch: EPOCH.to_owned(),
        file_ref: prepared.file_ref.clone(),
        generation: 1,
        manifest_key: manifest_key.clone(),
        manifest_sha256: sha.clone(),
        size: 0,
        chunk_size: CHUNK_SIZE,
        deleted: false,
        committed_at_ms: NOW as i64,
    };
    let head_etag = world
        .plane
        .publish_head(&head, None, token())
        .await
        .unwrap();

    // the publish retry adopts the head and completes the local side
    let outcome = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            key(),
            &prepared.file_ref,
            0,
            None,
            &bytes,
            NOW,
        ),
        token(),
    )
    .await
    .unwrap();
    assert_eq!(outcome.head_etag, head_etag.as_str());
    assert_eq!(outcome.revision, format!("c1-{}", &sha[..16]));
    assert_eq!(outcome.generation, 1);
    assert_eq!(outcome.seq, 1);
    assert!(!outcome.replayed, "the local generation was written now");
    assert_eq!(outcome.journal, JournalSync::Appended);
    assert_eq!(world.txn_state(&prepared.id), Some(TxnState::Complete));
    world
        .catalog
        .read(|conn| {
            let file = file_get(conn, key()).unwrap().unwrap();
            assert_eq!(file.generation, 1);
            assert_eq!(file.manifest_sha256.as_deref(), Some(sha.as_str()));
            Ok::<_, s3drive_catalog::pool::CatalogError>(())
        })
        .unwrap();
    let (control, _) = world.control_record(&prepared.id).await;
    assert_eq!(control.state, TxnState::Complete);
}

#[tokio::test]
async fn repeating_publish_is_idempotent() {
    let mut world = World::new();
    let prepared = world.prepare(key(), 0, true).await;
    let manifest = empty_manifest(&prepared.file_ref, 1, None, NOW as i64);
    let (bytes, _) = encode(&manifest);
    let request = req(
        &prepared.id,
        key(),
        &prepared.file_ref,
        0,
        None,
        &bytes,
        NOW,
    );
    let first = publish(&mut world.catalog, &world.plane, &request, token())
        .await
        .unwrap();
    let head_etag_before = world
        .bucket
        .object(&world.plane.head_key(&prepared.file_ref))
        .unwrap();
    let puts_after_first = world.bucket.counts().puts;

    let again = publish(&mut world.catalog, &world.plane, &request, token())
        .await
        .unwrap();
    assert!(again.replayed);
    assert_eq!(again.revision, first.revision);
    assert_eq!(again.head_etag, first.head_etag);
    assert_eq!(again.seq, first.seq);
    assert_eq!(again.generation, first.generation);
    assert_eq!(again.journal, JournalSync::Appended);

    // the head object was not rewritten and a replay writes no control object
    let head_etag_after = world
        .bucket
        .object(&world.plane.head_key(&prepared.file_ref))
        .unwrap();
    assert_eq!(head_etag_before, head_etag_after);
    assert_eq!(
        world.bucket.counts().puts,
        puts_after_first,
        "a replay writes no control object at all"
    );
    // seq and journal did not grow
    assert_eq!(world.seq(), 1);
    assert_eq!(
        world.plane.journal_since(0, token()).await.unwrap().len(),
        1
    );
    let (control, _) = world.control_record(&prepared.id).await;
    assert_eq!(control.state, TxnState::Complete);
}

#[tokio::test]
async fn manifest_already_stored_with_the_same_bytes_is_adopted() {
    let mut world = World::new();
    let prepared = world.prepare(key(), 0, true).await;
    let manifest = empty_manifest(&prepared.file_ref, 1, None, NOW as i64);
    let (bytes, sha) = encode(&manifest);
    let manifest_key = world.plane.manifest_key(&prepared.file_ref, 1);
    world.bucket.put_external(&manifest_key, &bytes);

    let outcome = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            key(),
            &prepared.file_ref,
            0,
            None,
            &bytes,
            NOW,
        ),
        token(),
    )
    .await
    .unwrap();
    assert_eq!(outcome.manifest_sha256, sha);
    assert_eq!(outcome.generation, 1);
    assert_eq!(outcome.seq, 1);
}

#[tokio::test]
async fn catalog_commit_and_txn_complete_are_one_transaction() {
    let mut world = World::new();
    let content = b"chunk one";
    let id_hex = "ab".repeat(32);
    let (chunk_id, checksum, anchor) = world.insert_chunk(content, &id_hex);

    // generation 1 publishes for real against the ready chunk
    let first = world.prepare(key(), 0, true).await;
    let manifest1 = Manifest {
        format: 1,
        file_ref: first.file_ref.clone(),
        generation: 1,
        parent_generation: None,
        size: content.len() as u64,
        chunk_size: CHUNK_SIZE,
        block_size: BLOCK_SIZE,
        chunks: vec![ManifestChunk {
            index: 0,
            id: chunk_id.clone(),
            size: content.len() as u32,
            checksum,
            encoding: ChunkEncoding::Raw,
            blocks_digest: anchor,
        }],
        created_at_ms: NOW as i64,
        enc: None,
    };
    let (bytes1, _) = encode(&manifest1);
    let first_outcome = publish(
        &mut world.catalog,
        &world.plane,
        &req(&first.id, key(), &first.file_ref, 0, None, &bytes1, NOW),
        token(),
    )
    .await
    .unwrap();
    assert_eq!(first_outcome.generation, 1);
    assert_eq!(world.seq(), 1);

    // a stray generation row at 2 makes the local generation INSERT fail after
    // the head is out: the txn-complete write must roll back with it
    world
        .catalog
        .write_immediate(|tx| -> Result<(), TxnError> {
            tx.execute(
                "INSERT INTO chunk_generations(file_key, generation, manifest_key,
                        manifest_sha256, size, chunk_size, chunk_count, parent_generation,
                        created_at_ms)
                 VALUES (?1, 2, ?2, ?3, ?4, ?5, 1, 1, ?6)",
                rusqlite::params![
                    key(),
                    ".s3drive/chunks/manifests/dummy/00000000000000000002.cbor",
                    "aa".repeat(32),
                    content.len() as i64,
                    CHUNK_SIZE as i64,
                    NOW as i64
                ],
            )?;
            Ok(())
        })
        .unwrap();
    let prepared = world.prepare(key(), 1, true).await;
    let manifest2 = Manifest {
        format: 1,
        file_ref: prepared.file_ref.clone(),
        generation: 2,
        parent_generation: Some(1),
        size: content.len() as u64,
        chunk_size: CHUNK_SIZE,
        block_size: BLOCK_SIZE,
        chunks: vec![ManifestChunk {
            index: 0,
            id: chunk_id.clone(),
            size: content.len() as u32,
            checksum,
            encoding: ChunkEncoding::Raw,
            blocks_digest: anchor,
        }],
        created_at_ms: NOW as i64 + 1,
        enc: None,
    };
    let (bytes2, sha2) = encode(&manifest2);
    let prev = etag(&first_outcome.head_etag);

    let error = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            key(),
            &prepared.file_ref,
            1,
            Some(&prev),
            &bytes2,
            NOW + 2,
        ),
        token(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            error,
            TxnError::Files(s3drive_catalog::pool::FilesError::Catalog(
                s3drive_catalog::pool::CatalogError::Sqlite(_)
            ))
        ),
        "{error:?}"
    );
    // the txn update rolled back with the generation commit
    assert_eq!(world.txn_state(&prepared.id), Some(TxnState::Commit));
    world
        .catalog
        .read(|conn| {
            let file = file_get(conn, key()).unwrap().unwrap();
            assert_eq!(file.generation, 1);
            let stray = generation_get(conn, key(), 2).unwrap().unwrap();
            assert_eq!(stray.manifest_sha256, "aa".repeat(32));
            Ok::<_, s3drive_catalog::pool::CatalogError>(())
        })
        .unwrap();
    assert_eq!(world.seq(), 1);
    // the head was already published (head-first): it is what recovery rolls
    // forward from
    let (head, _) = world
        .plane
        .read_head(&prepared.file_ref, token())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(head.generation, 2);
    assert_eq!(head.manifest_sha256, sha2);
    let (control, _) = world.control_record(&prepared.id).await;
    assert_eq!(control.state, TxnState::Commit);
}

#[tokio::test]
async fn publish_refuses_missing_unready_or_mismatched_chunks_before_the_head() {
    let mut world = World::new();
    let content = b"chunk one";
    let id_hex = "cd".repeat(32);
    let chunk_id = ChunkId::parse(&id_hex).unwrap();
    let digest: [u8; 32] = {
        use sha2::{Digest as _, Sha256};
        Sha256::digest(content).into()
    };
    let checksum = Digest32::sha256(digest);
    let anchor = blocks_digest_anchor(&[digest]);
    let build = |file_ref: &FileRef, checksum: Digest32| Manifest {
        format: 1,
        file_ref: file_ref.clone(),
        generation: 1,
        parent_generation: None,
        size: content.len() as u64,
        chunk_size: CHUNK_SIZE,
        block_size: BLOCK_SIZE,
        chunks: vec![ManifestChunk {
            index: 0,
            id: chunk_id.clone(),
            size: content.len() as u32,
            checksum,
            encoding: ChunkEncoding::Raw,
            blocks_digest: anchor,
        }],
        created_at_ms: NOW as i64,
        enc: None,
    };

    // 1. the chunk row is missing: refused before any control write
    let prepared = world.prepare(key(), 0, true).await;
    let manifest = build(&prepared.file_ref, checksum);
    let (bytes, _) = encode(&manifest);
    let manifest_key = world.plane.manifest_key(&prepared.file_ref, 1);
    let error = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            key(),
            &prepared.file_ref,
            0,
            None,
            &bytes,
            NOW,
        ),
        token(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            error,
            TxnError::Files(s3drive_catalog::pool::FilesError::ChunkNotFound(_))
        ),
        "{error:?}"
    );
    assert_eq!(world.txn_state(&prepared.id), Some(TxnState::Aborted));
    assert!(
        world
            .plane
            .read_head(&prepared.file_ref, token())
            .await
            .unwrap()
            .is_none()
    );
    assert!(world.bucket.object(&manifest_key).is_none());
    assert_eq!(world.seq(), 0);
    let (control, _) = world.control_record(&prepared.id).await;
    assert_eq!(control.state, TxnState::Aborted);

    // 2. the chunk row exists but is not ready yet
    world.insert_chunk(content, &id_hex);
    world
        .catalog
        .write_immediate(|tx| -> Result<(), TxnError> {
            tx.execute(
                "UPDATE chunks SET ready = 0 WHERE id = ?1",
                rusqlite::params![id_hex],
            )?;
            Ok(())
        })
        .unwrap();
    let prepared = world.prepare(key(), 0, true).await;
    let manifest = build(&prepared.file_ref, checksum);
    let (bytes, _) = encode(&manifest);
    let error = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            key(),
            &prepared.file_ref,
            0,
            None,
            &bytes,
            NOW,
        ),
        token(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            error,
            TxnError::Files(s3drive_catalog::pool::FilesError::InvalidRef { .. })
        ),
        "{error:?}"
    );
    assert_eq!(world.txn_state(&prepared.id), Some(TxnState::Aborted));
    assert!(
        world
            .plane
            .read_head(&prepared.file_ref, token())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(world.seq(), 0);

    // 3. the chunk is ready but its checksum disagrees with the manifest ref
    world
        .catalog
        .write_immediate(|tx| -> Result<(), TxnError> {
            tx.execute(
                "UPDATE chunks SET ready = 1 WHERE id = ?1",
                rusqlite::params![id_hex],
            )?;
            Ok(())
        })
        .unwrap();
    let prepared = world.prepare(key(), 0, true).await;
    let manifest = build(&prepared.file_ref, Digest32::sha256([0_u8; 32]));
    let (bytes, _) = encode(&manifest);
    let error = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            key(),
            &prepared.file_ref,
            0,
            None,
            &bytes,
            NOW,
        ),
        token(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            error,
            TxnError::Files(s3drive_catalog::pool::FilesError::InvalidRef { .. })
        ),
        "{error:?}"
    );
    assert!(
        world
            .plane
            .read_head(&prepared.file_ref, token())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(world.seq(), 0);

    // 4. a ready chunk that matches the ref publishes normally
    let prepared = world.prepare(key(), 0, true).await;
    let manifest = build(&prepared.file_ref, checksum);
    let (bytes, sha) = encode(&manifest);
    let outcome = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            key(),
            &prepared.file_ref,
            0,
            None,
            &bytes,
            NOW,
        ),
        token(),
    )
    .await
    .unwrap();
    assert_eq!(outcome.generation, 1);
    assert_eq!(outcome.manifest_sha256, sha);
    assert_eq!(world.seq(), 1);
    assert_eq!(world.txn_state(&prepared.id), Some(TxnState::Complete));
}

#[tokio::test]
async fn a_behind_control_record_is_left_for_recovery() {
    let mut world = World::new();
    let prepared = world.prepare(key(), 0, false).await;
    assert_eq!(
        world.control_record(&prepared.id).await.0.state,
        TxnState::Prepare
    );
    let manifest = empty_manifest(&prepared.file_ref, 1, None, NOW as i64);
    let (bytes, _) = encode(&manifest);

    let outcome = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            key(),
            &prepared.file_ref,
            0,
            None,
            &bytes,
            NOW,
        ),
        token(),
    )
    .await
    .unwrap();
    assert_eq!(outcome.generation, 1);
    assert_eq!(world.txn_state(&prepared.id), Some(TxnState::Complete));
    // the control record was not illegally jumped prepare -> commit/complete
    let (control, _) = world.control_record(&prepared.id).await;
    assert_eq!(control.state, TxnState::Prepare);
    assert_eq!(control.manifest_sha256, None);
}

#[tokio::test]
async fn unreachable_head_leaves_the_transaction_at_commit_and_a_retry_finishes() {
    let mut world = World::new();
    let prepared = world.prepare(key(), 0, true).await;
    let manifest = empty_manifest(&prepared.file_ref, 1, None, NOW as i64);
    let (bytes, _) = encode(&manifest);
    let request = req(
        &prepared.id,
        key(),
        &prepared.file_ref,
        0,
        None,
        &bytes,
        NOW,
    );
    world.bucket.fail_puts_under(".s3drive/chunks/heads/");

    let error = publish(&mut world.catalog, &world.plane, &request, token())
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            TxnError::Control(s3drive_transaction::ControlError::Storage(
                StorageError::Unavailable { .. }
            ))
        ),
        "{error:?}"
    );
    assert_eq!(
        world.txn_state(&prepared.id),
        Some(TxnState::Commit),
        "a storage failure before the head leaves the row at commit for recovery"
    );
    world
        .catalog
        .read(|conn| {
            assert!(file_get(conn, key()).unwrap().is_none());
            Ok::<_, s3drive_catalog::pool::CatalogError>(())
        })
        .unwrap();
    assert_eq!(world.seq(), 0);
    assert!(
        world
            .plane
            .journal_since(0, token())
            .await
            .unwrap()
            .is_empty()
    );
    let (control, _) = world.control_record(&prepared.id).await;
    assert_eq!(control.state, TxnState::Commit);

    world.bucket.allow_puts();
    let outcome = publish(&mut world.catalog, &world.plane, &request, token())
        .await
        .unwrap();
    assert_eq!(outcome.generation, 1);
    assert_eq!(outcome.seq, 1);
    assert_eq!(outcome.journal, JournalSync::Appended);
    assert_eq!(world.txn_state(&prepared.id), Some(TxnState::Complete));
}

#[tokio::test]
async fn journal_failure_is_reported_behind_and_the_commit_stands() {
    let mut world = World::new();
    let prepared = world.prepare(key(), 0, true).await;
    let manifest = empty_manifest(&prepared.file_ref, 1, None, NOW as i64);
    let (bytes, _) = encode(&manifest);
    let request = req(
        &prepared.id,
        key(),
        &prepared.file_ref,
        0,
        None,
        &bytes,
        NOW,
    );
    world.bucket.fail_puts_under(".s3drive/chunks/journal/");

    let outcome = publish(&mut world.catalog, &world.plane, &request, token())
        .await
        .unwrap();
    assert_eq!(outcome.journal, JournalSync::Behind);
    assert_eq!(world.seq(), 1);
    assert_eq!(world.txn_state(&prepared.id), Some(TxnState::Complete));
    world
        .catalog
        .read(|conn| {
            let file = file_get(conn, key()).unwrap().unwrap();
            assert_eq!(file.generation, 1);
            Ok::<_, s3drive_catalog::pool::CatalogError>(())
        })
        .unwrap();
    assert!(
        world
            .plane
            .journal_since(0, token())
            .await
            .unwrap()
            .is_empty()
    );

    // the control member is back: a retry settles the record at the same seq
    world.bucket.allow_puts();
    let again = publish(&mut world.catalog, &world.plane, &request, token())
        .await
        .unwrap();
    assert!(again.replayed);
    assert_eq!(again.journal, JournalSync::Appended);
    assert_eq!(again.seq, 1);
    let records = world.plane.journal_since(0, token()).await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].seq, 1);
}

#[tokio::test]
async fn a_tampered_journal_chain_is_a_hard_refusal() {
    let mut world = World::new();
    let _first = publish_first(&mut world, key(), NOW).await;
    let journal_key = world.plane.journal_record_key(1);
    world.bucket.tamper(&journal_key, |bytes| {
        let mut edited = bytes.to_vec();
        let at = edited.len() / 2;
        edited[at] = if edited[at] == b'a' { b'b' } else { b'a' };
        edited
    });

    let prepared = world.prepare(key(), 1, true).await;
    let prev = world
        .plane
        .read_head(&prepared.file_ref, token())
        .await
        .unwrap()
        .unwrap()
        .1;
    let manifest = empty_manifest(&prepared.file_ref, 2, Some(1), NOW as i64 + 1);
    let (bytes, _) = encode(&manifest);
    let error = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            key(),
            &prepared.file_ref,
            1,
            Some(&prev),
            &bytes,
            NOW + 5,
        ),
        token(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            error,
            TxnError::Control(s3drive_transaction::ControlError::ChainBroken { .. })
                | TxnError::Control(s3drive_transaction::ControlError::Corrupt { .. })
        ),
        "{error:?}"
    );
    // the local commit already landed (the head was published before the
    // journal write); a broken chain is named loudly, not swallowed
    assert_eq!(world.txn_state(&prepared.id), Some(TxnState::Complete));
}

#[tokio::test]
async fn unknown_transaction_and_illegal_state_are_refused() {
    let mut world = World::new();
    let ref_for_ghost = FileRef::of_key(key());
    let manifest = empty_manifest(&ref_for_ghost, 1, None, NOW as i64);
    let (bytes, _) = encode(&manifest);

    let calls_before = world.bucket.total_calls();
    let unknown = publish(
        &mut world.catalog,
        &world.plane,
        &req("ghost", key(), &ref_for_ghost, 0, None, &bytes, NOW),
        token(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(unknown, TxnError::UnknownTxn { .. }),
        "{unknown:?}"
    );
    assert_eq!(
        world.bucket.total_calls(),
        calls_before,
        "a missing catalog row is refused before any control call"
    );

    // a row stuck at upload: publish is an illegal transition and aborts it
    let start =
        s3drive_transaction::TxnStart::new(TxnKind::Put, other_key(), 0, CHUNK_SIZE, 0, NOW)
            .with_id("stuck-at-upload");
    let ref_stuck = start.file_ref.clone();
    let control = TxnRecord {
        format: TXN_FORMAT_VERSION,
        id: "stuck-at-upload".to_owned(),
        kind: TxnKind::Put,
        file_ref: ref_stuck.clone(),
        file_key: other_key().to_owned(),
        base_generation: 0,
        new_generation: 1,
        state: TxnState::Prepare,
        manifest_sha256: None,
        size: 0,
        updated_at_ms: NOW as i64,
    };
    world
        .plane
        .write_txn(&control, None, token())
        .await
        .unwrap();
    world
        .catalog
        .write_immediate(|tx| begin_txn(tx, &start))
        .unwrap();
    for next in [TxnState::Generate, TxnState::Upload] {
        world
            .catalog
            .write_immediate(|tx| advance_txn(tx, "stuck-at-upload", next, NOW))
            .unwrap();
    }
    let manifest = empty_manifest(&ref_stuck, 1, None, NOW as i64);
    let (bytes, _) = encode(&manifest);
    let error = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            "stuck-at-upload",
            other_key(),
            &ref_stuck,
            0,
            None,
            &bytes,
            NOW,
        ),
        token(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            error,
            TxnError::IllegalTransition {
                from: TxnState::Upload,
                to: TxnState::Commit
            }
        ),
        "{error:?}"
    );
    assert_eq!(
        world.txn_state("stuck-at-upload"),
        Some(TxnState::Aborted),
        "an explicit illegal-state refusal aborts the row"
    );
    assert!(
        world
            .plane
            .read_head(&ref_stuck, token())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn manifest_and_request_mismatches_are_refused() {
    let mut world = World::new();

    // garbage manifest bytes
    let prepared = world.prepare(key(), 0, true).await;
    let error = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            key(),
            &prepared.file_ref,
            0,
            None,
            b"junk",
            NOW,
        ),
        token(),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, TxnError::Manifest(_)), "{error:?}");
    assert_eq!(world.txn_state(&prepared.id), Some(TxnState::Aborted));

    // wrong generation in the manifest
    let prepared = world.prepare(key(), 0, true).await;
    let manifest = empty_manifest(&prepared.file_ref, 2, Some(1), NOW as i64);
    let (bytes, _) = encode(&manifest);
    let error = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            key(),
            &prepared.file_ref,
            0,
            None,
            &bytes,
            NOW,
        ),
        token(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, TxnError::InvalidRequest { .. }),
        "{error:?}"
    );

    // wrong parent_generation
    let prepared = world.prepare(key(), 1, true).await;
    let manifest = empty_manifest(&prepared.file_ref, 2, None, NOW as i64);
    let (bytes, _) = encode(&manifest);
    let error = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            key(),
            &prepared.file_ref,
            1,
            None,
            &bytes,
            NOW,
        ),
        token(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, TxnError::InvalidRequest { .. }),
        "{error:?}"
    );

    // file_ref that is not blake3(file_key)
    let other_ref = FileRef::of_key(other_key());
    let manifest = empty_manifest(&other_ref, 1, None, NOW as i64);
    let (bytes, _) = encode(&manifest);
    let error = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            prepared.id.as_str(),
            key(),
            &other_ref,
            0,
            None,
            &bytes,
            NOW,
        ),
        token(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, TxnError::InvalidRequest { .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn cancelled_request_does_no_work() {
    let mut world = World::new();
    let prepared = world.prepare(key(), 0, true).await;
    let manifest = empty_manifest(&prepared.file_ref, 1, None, NOW as i64);
    let (bytes, _) = encode(&manifest);
    let calls_before = world.bucket.total_calls();
    let cancel = CancellationToken::new();
    cancel.cancel();

    let error = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            key(),
            &prepared.file_ref,
            0,
            None,
            &bytes,
            NOW,
        ),
        cancel,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            error,
            TxnError::Control(s3drive_transaction::ControlError::Cancelled)
        ),
        "{error:?}"
    );
    assert_eq!(
        world.bucket.total_calls(),
        calls_before,
        "zero member calls"
    );
    assert_eq!(
        world.txn_state(&prepared.id),
        Some(TxnState::Verify),
        "a cancelled call leaves the transaction where it was"
    );
    assert!(
        world
            .plane
            .read_head(&prepared.file_ref, token())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn a_control_record_of_another_file_is_refused_and_aborted() {
    let mut world = World::new();
    let prepared = world.prepare(key(), 0, true).await;
    let manifest = empty_manifest(&prepared.file_ref, 1, None, NOW as i64);
    let (bytes, _) = encode(&manifest);
    // overwrite the control record with one naming another file
    let (mut record, etag) = world.control_record(&prepared.id).await;
    record.file_key = other_key().to_owned();
    record.file_ref = FileRef::of_key(other_key());
    record.updated_at_ms += 1;
    world
        .plane
        .write_txn(&record, Some(&etag), token())
        .await
        .unwrap();

    let error = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            key(),
            &prepared.file_ref,
            0,
            None,
            &bytes,
            NOW,
        ),
        token(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, TxnError::InvalidRequest { .. }),
        "{error:?}"
    );
    assert_eq!(world.txn_state(&prepared.id), Some(TxnState::Aborted));
    assert_eq!(world.seq(), 0);
}

#[tokio::test]
async fn a_complete_or_aborted_control_record_refuses_and_aborts_locally() {
    let mut world = World::new();
    // a complete control record with no manifest digest is a broken record
    let prepared = world.prepare(key(), 0, true).await;
    world.advance_control(&prepared.id, TxnState::Commit).await;
    world
        .advance_control(&prepared.id, TxnState::Complete)
        .await;
    let manifest = empty_manifest(&prepared.file_ref, 1, None, NOW as i64);
    let (bytes, _) = encode(&manifest);
    let error = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            key(),
            &prepared.file_ref,
            0,
            None,
            &bytes,
            NOW,
        ),
        token(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, TxnError::PreconditionFailed { .. }),
        "{error:?}"
    );

    // a control record already aborted stops a fresh transaction
    let prepared = world.prepare(other_key(), 0, true).await;
    world.advance_control(&prepared.id, TxnState::Aborted).await;
    let manifest = empty_manifest(&prepared.file_ref, 1, None, NOW as i64);
    let (bytes, _) = encode(&manifest);
    let error = publish(
        &mut world.catalog,
        &world.plane,
        &req(
            &prepared.id,
            other_key(),
            &prepared.file_ref,
            0,
            None,
            &bytes,
            NOW,
        ),
        token(),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, TxnError::Aborted { .. }), "{error:?}");
    assert_eq!(world.txn_state(&prepared.id), Some(TxnState::Aborted));
}

#[test]
fn file_commit_payload_roundtrip_and_limits() {
    let payload = FileCommitPayload {
        format: FILE_COMMIT_PAYLOAD_FORMAT,
        file_key: "s3drive/data/a.bin".to_owned(),
        file_ref: "bb".repeat(32),
        generation: 2,
        parent_generation: Some(1),
        manifest_key: ".s3drive/chunks/manifests/x/00000000000000000002.cbor".to_owned(),
        manifest_sha256: "aa".repeat(32),
        size: 10,
        chunk_size: CHUNK_SIZE,
        committed_at_ms: NOW,
    };
    let bytes = payload.to_json().unwrap();
    assert_eq!(FileCommitPayload::from_json(&bytes).unwrap(), payload);

    // unknown field and garbage are refused
    let mut text = String::from_utf8(bytes.clone()).unwrap();
    text.truncate(text.len() - 1);
    text.push_str(",\"extra\":1}");
    assert!(FileCommitPayload::from_json(text.as_bytes()).is_err());
    assert!(FileCommitPayload::from_json(b"not json").is_err());

    // newer format is named as such
    let mut newer = payload.clone();
    newer.format = 2;
    assert!(matches!(
        newer.to_json(),
        Err(TxnError::FormatTooNew {
            found: 2,
            supported: 1
        })
    ));

    // bad generation / parent
    let mut bad = payload.clone();
    bad.generation = 0;
    assert!(matches!(
        bad.to_json(),
        Err(TxnError::InvalidRequest { .. })
    ));
    let mut bad = payload.clone();
    bad.parent_generation = Some(2);
    assert!(matches!(
        bad.to_json(),
        Err(TxnError::InvalidRequest { .. })
    ));

    // over the payload cap is refused before parsing
    let huge = vec![b' '; 8 << 20 | 1];
    assert!(matches!(
        FileCommitPayload::from_json(&huge),
        Err(TxnError::InvalidRequest { .. })
    ));
}
