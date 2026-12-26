//! Chunk engine crash/fault tests: every row of the design's crash-recovery
//! matrix (§5.4) driven through the real `ChunkStore`, `ChunkControlPlane`,
//! `Fleet`, `PieceWriter`, GC and recovery over a real catalog file.
//!
//! A "crash" here is a dropped future (the member call hangs and the test
//! drops the caller on a timeout) followed by `world.crash()` and a fresh
//! mount over the same catalog file and the same fake buckets. The wire faults
//! live in `chunk_support::ProbeStore`: refuse-before, apply-then-fail (lost
//! answer) and hang-before/after (process death mid-call).

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod chunk_support;

use std::time::Duration;

use chunk_support::*;
use s3drive_catalog::pool::journal::piece_intent_at;
use s3drive_catalog::pool::model::{PieceIntentState, PieceState};
use s3drive_catalog::pool::{CatalogError, FileState, FileTombstone, tombstone_file};
use s3drive_chunk::ChunkPolicy;
use s3drive_core::{Etag, ReadCondition, WriteCondition};
use s3drive_fault_tests::fleet::Method as WireMethod;
use s3drive_manifest::{FileRef, HEAD_FORMAT_VERSION, HeadRecord, Protection};
use s3drive_storage::StorageError;
use s3drive_transaction::TxnState;

const KEY: &str = "docs/data.bin";
const KEY2: &str = "docs/other.bin";

fn world(tag: &str) -> ChunkWorld {
    ChunkWorld::new(tag, &[("a", "d1"), ("b", "d2"), ("c", "d3")])
}

fn ec_world(tag: &str) -> ChunkWorld {
    let policy = ChunkPolicy {
        protection: Protection::Ec42,
        write_concurrency: 1,
        ..chunk_policy()
    };
    ChunkWorld::with_policy(
        tag,
        &[
            ("a", "d1"),
            ("b", "d2"),
            ("c", "d3"),
            ("d", "d4"),
            ("e", "d5"),
            ("f", "d6"),
        ],
        policy,
    )
}

/// Run `future` and drop it after a short timeout. Under a `HangBefore` /
/// `HangAfter` wire rule this is a process death mid-call: the caller never
/// resumes and its cleanup code never runs.
async fn dies_mid_flight<T>(future: impl std::future::Future<Output = T>) -> bool {
    drop_after(Duration::from_millis(60), future)
        .await
        .is_none()
}

async fn control_head(world: &ChunkWorld, key: &str) -> Option<(HeadRecord, Etag)> {
    world
        .plane()
        .read_head(&FileRef::of_key(key), token())
        .await
        .unwrap()
}

/// The seam's current quoted revision of a committed file (`"c<gen>-<sha16>"`).
fn current_etag(world: &ChunkWorld, key: &str) -> Etag {
    let row = world.file_row(key).unwrap();
    let sha = row.manifest_sha256.unwrap();
    Etag::new(format!("\"c{}-{}\"", row.generation, &sha[..16])).unwrap()
}

#[path = "chunk_support/crash_edges.rs"]
mod crash_edges;
#[path = "chunk_support/crash_gc.rs"]
mod crash_gc;
#[path = "chunk_support/crash_intents.rs"]
mod crash_intents;
#[path = "chunk_support/crash_multipart.rs"]
mod crash_multipart;

/// The one member whose member prefix holds a data object; fails when zero or
/// several members hold one (a single-piece crash leaves exactly one).
async fn landed_data_member(world: &ChunkWorld) -> &'static str {
    let mut members = Vec::new();
    for member in ["a", "b", "c"] {
        if world.data_object_count(member).await == 1 {
            // leak the short static name from a fixed table instead of the loop
            members.push(match member {
                "a" => "a",
                "b" => "b",
                _ => "c",
            });
        }
    }
    assert_eq!(
        members.len(),
        1,
        "exactly one member must hold the landed piece, held: {members:?}"
    );
    members[0]
}

fn open_txn_states(world: &ChunkWorld) -> Vec<String> {
    world.read(|conn| {
        let mut statement = conn.prepare(
            "SELECT state FROM chunk_transactions WHERE state NOT IN ('complete', 'aborted') ORDER BY id",
        )?;
        let mut rows = statement.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(row.get::<_, String>(0)?);
        }
        Ok::<_, CatalogError>(out)
    })
}

fn txn_id_of(world: &ChunkWorld) -> String {
    world.read(|conn| {
        let id: String = conn.query_row(
            "SELECT id FROM chunk_transactions ORDER BY created_at_ms DESC, id DESC LIMIT 1",
            [],
            |row| row.get(0),
        )?;
        Ok::<_, CatalogError>(id)
    })
}

// ---------------------------------------------------------------------------
// chunk transaction crash matrix (§5.4 B)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn put_crashed_after_prepare_rolls_back_with_nothing_left() {
    let mut world = world("crash-prepare");
    // The control transaction record is written right after the local PREPARE
    // row; hang there (the catalog guard is not held across this await).
    world.probe("a").arm(
        Some(WireMethod::Put),
        Some("/transactions/"),
        0,
        Effect::HangBefore,
    );
    let data = content(1, 512);
    assert!(
        dies_mid_flight(world.put_cond(KEY, data.clone(), WriteCondition::CreateNew)).await,
        "the put must be parked in the control transaction write, not finish"
    );
    assert_eq!(open_txn_states(&world), vec!["prepare"]);
    assert_eq!(world.count_chunk_rows(), 0);
    assert_eq!(world.count_reservations(), 0);
    assert!(world.file_row(KEY).is_none());

    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(report.rolled_back, 1, "{report:?}");
    assert_eq!(report.txns[0].state, TxnState::Prepare);
    assert!(world.file_row(KEY).is_none());
    assert!(control_head(&world, KEY).await.is_none());
    assert_eq!(world.count_chunk_rows(), 0);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn put_crashed_during_upload_before_any_piece_lands_leaves_no_garbage() {
    let mut world = world("crash-upload-before");
    world.hub_arm(
        Some(WireMethod::Put),
        Some("chunks/r/"),
        0,
        Effect::HangBefore,
    );
    let data = content(2, 768);
    assert!(
        dies_mid_flight(world.put_cond(KEY, data.clone(), WriteCondition::CreateNew)).await,
        "the put must be parked in the piece put"
    );
    // The window before any member write: txn at upload, an unready chunk row,
    // a held reservation and a pending write_piece intent; no bytes anywhere.
    assert_eq!(open_txn_states(&world), vec!["upload"]);
    assert_eq!(world.count_ready_zero_chunks(), 1);
    assert_eq!(world.count_piece_rows(), 0);
    assert_eq!(world.count_reservations(), 1);
    assert_eq!(world.count_open_intents(), 1);
    for member in ["a", "b", "c"] {
        assert_eq!(
            world.data_object_count(member).await,
            0,
            "member {member} got bytes before its put answered"
        );
    }
    assert!(world.file_row(KEY).is_none());

    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(
        report.rolled_back, 2,
        "one abandoned intent + one txn: {report:?}"
    );
    assert_eq!(
        report.intents[0].outcome,
        s3drive_transaction::IntentRecoveryOutcome::RolledBack
    );
    assert_eq!(
        report.txns[0].outcome,
        s3drive_transaction::TxnRecoveryOutcome::RolledBack
    );
    assert_eq!(report.txns[0].state, TxnState::Upload);
    // The unready chunk row with no pieces is removed by the rollback, the
    // reservation is released and no piece row was invented.
    assert_eq!(world.count_chunk_rows(), 0);
    assert_eq!(world.count_reservations(), 0);
    assert_eq!(world.count_piece_rows(), 0);
    assert_eq!(
        world.indexed_used("a") + world.indexed_used("b") + world.indexed_used("c"),
        0
    );
    for member in ["a", "b", "c"] {
        assert_eq!(world.data_object_count(member).await, 0);
    }
    assert!(world.file_row(KEY).is_none());
    assert!(control_head(&world, KEY).await.is_none());
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn put_crashed_after_the_piece_landed_adopts_it_and_gc_collects_it() {
    let mut world = world("crash-upload-after");
    world.hub_arm(
        Some(WireMethod::Put),
        Some("chunks/r/"),
        0,
        Effect::HangAfter,
    );
    let data = content(3, 900);
    assert!(
        dies_mid_flight(world.put_cond(KEY, data.clone(), WriteCondition::CreateNew)).await,
        "the put must be parked after the piece landed"
    );
    let landed_member = landed_data_member(&world).await;
    assert_eq!(world.count_piece_rows(), 0, "the catalog commit never ran");
    assert_eq!(world.count_open_intents(), 1);
    assert_eq!(world.count_reservations(), 1);

    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(report.adopted, 1, "{report:?}");
    assert_eq!(report.rolled_forward, 1);
    assert_eq!(
        report.txns[0].outcome,
        s3drive_transaction::TxnRecoveryOutcome::RolledBack
    );
    // The piece row was adopted (ledger now counts the bytes), the chunk stays
    // unready and unreferenced: the file is not visible.
    assert_eq!(world.count_piece_rows(), 1);
    let chunk_hex = world.read(|conn| {
        let hex: String =
            conn.query_row("SELECT chunk_id FROM chunk_pieces", [], |row| row.get(0))?;
        Ok::<_, CatalogError>(hex)
    });
    assert_eq!(world.pieces_of(&chunk_hex).len(), 1);
    assert_eq!(world.pieces_of(&chunk_hex)[0].state, PieceState::Present);
    assert_eq!(world.indexed_used(landed_member), data.len() as u64);
    assert_eq!(world.count_reservations(), 0);
    assert!(!world.chunk(&chunk_hex).unwrap().ready);
    assert!(world.file_row(KEY).is_none());
    assert!(control_head(&world, KEY).await.is_none());
    world.check_local_invariants();

    // GC is the only thing that removes an aborted transaction's chunks.
    let now = now_real_ms();
    let plan = world.gc_mark(now).await;
    assert_eq!(plan.candidates, 1, "{plan:?}");
    let swept = world.gc_sweep(now, 0).await;
    assert_eq!(swept.swept_chunks, 1, "{swept:?}");
    assert_eq!(swept.swept_pieces, 1, "{swept:?}");
    assert_eq!(world.count_chunk_rows(), 0);
    assert_eq!(world.count_piece_rows(), 0);
    assert_eq!(world.indexed_used(landed_member), 0);
    assert_eq!(world.data_object_count(landed_member).await, 0);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn put_crashed_with_a_foreign_object_under_the_piece_key_flags_it_and_keeps_it() {
    let mut world = world("crash-upload-foreign");
    world.hub_arm(
        Some(WireMethod::Put),
        Some("chunks/r/"),
        0,
        Effect::HangAfter,
    );
    let data = content(4, 700);
    assert!(dies_mid_flight(world.put_cond(KEY, data.clone(), WriteCondition::CreateNew)).await);
    let landed_member = landed_data_member(&world).await;
    let foreign = b"somebody else wrote these bytes here";
    let piece_key = world.read(|conn| {
        let key: String = conn.query_row(
            "SELECT dst_physical FROM piece_journal WHERE state = 'pending'",
            [],
            |row| row.get(0),
        )?;
        Ok::<_, CatalogError>(key)
    });
    // The piece landed and then another writer replaced the object.
    world
        .fake_member(landed_member)
        .put_external(&piece_key, foreign);

    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(report.flagged, 1, "{report:?}");
    assert_eq!(
        report.intents[0].outcome,
        s3drive_transaction::IntentRecoveryOutcome::Flagged
    );
    assert_eq!(world.count_reservations(), 0);
    assert_eq!(
        world.count_piece_rows(),
        0,
        "foreign bytes are never adopted"
    );
    assert_eq!(world.indexed_used(landed_member), 0);
    assert_eq!(
        world
            .fake_member(landed_member)
            .object(&piece_key)
            .as_deref(),
        Some(&foreign[..]),
        "the foreign object must be untouched"
    );
    assert_eq!(
        world.read(|conn| piece_intent_at(conn, 1)).unwrap().state,
        PieceIntentState::Failed
    );
    world.check_local_invariants();
}

#[tokio::test]
async fn put_crashed_during_ec_upload_leaves_partial_shards_for_gc() {
    let mut world = ec_world("crash-ec-partial");
    // write_concurrency = 1 and the hub skips two shard puts: two shards land,
    // the third hangs before writing anything.
    world.hub_arm(
        Some(WireMethod::Put),
        Some("chunks/e/"),
        2,
        Effect::HangBefore,
    );
    let data = content(5, 2000);
    assert!(dies_mid_flight(world.put_cond(KEY, data.clone(), WriteCondition::CreateNew)).await);
    let shards_landed = world.all_data_object_count().await;
    assert_eq!(shards_landed, 2, "two shards of the EC chunk landed");
    assert_eq!(world.count_open_intents(), 6);
    assert_eq!(world.count_reservations(), 6);
    assert_eq!(open_txn_states(&world), vec!["upload"]);

    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(
        report.adopted, 2,
        "two shards are adopted, four abandoned: {report:?}"
    );
    assert_eq!(report.rolled_back, 5, "four intents + the txn: {report:?}");
    assert_eq!(world.count_piece_rows(), 2);
    assert_eq!(world.count_reservations(), 0);
    let chunk_hex = world.read(|conn| {
        let hex: String = conn.query_row("SELECT id FROM chunks", [], |row| row.get(0))?;
        Ok::<_, CatalogError>(hex)
    });
    let chunk = world.chunk(&chunk_hex).unwrap();
    assert_eq!(chunk.encoding, s3drive_catalog::pool::ChunkEncoding::Ec42);
    assert!(!chunk.ready);
    assert!(world.file_row(KEY).is_none());
    world.check_local_invariants();

    // Sweep deletes the two shards, then the chunk row, and the ledger drops.
    let now = now_real_ms();
    assert_eq!(world.gc_mark(now).await.candidates, 1);
    let swept = world.gc_sweep(now, 0).await;
    assert_eq!(swept.swept_pieces, 2, "{swept:?}");
    assert_eq!(swept.swept_chunks, 1, "{swept:?}");
    assert_eq!(world.count_chunk_rows(), 0);
    for row in world.capacity_rows() {
        assert_eq!(row.indexed_used, 0);
    }
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn put_crashed_after_verify_before_manifest_rolls_back_and_keeps_the_old_generation() {
    let mut world = world("crash-verify");
    let old = content(6, 600);
    let old_out = world.put_new(KEY, old.clone()).await;
    let old_rev = revision_etag(&old_out.revision);
    let new_data = content(7, 800);
    // The manifest put is the first control write of COMMIT; refusing it
    // before it lands leaves the transaction at VERIFY with chunks ready.
    world
        .probe("a")
        .arm_put_before("/manifests/", Wire::Unavailable);
    let failed = world
        .put_cond(KEY, new_data.clone(), WriteCondition::MatchEtag(old_rev))
        .await;
    assert!(
        matches!(failed, Err(StorageError::Unavailable { .. })),
        "{failed:?}"
    );
    assert_eq!(open_txn_states(&world), vec!["verify"]);
    assert_eq!(world.count_ready_zero_chunks(), 0);
    // one chunk from gen1 and one from gen2, both ready
    assert_eq!(world.count_chunk_rows(), 2);
    assert!(
        control_head(&world, KEY)
            .await
            .is_some_and(|(head, _)| head.generation == 1)
    );

    world.crash();
    world.mount();
    assert_eq!(
        world.get_full(KEY).await.unwrap(),
        old,
        "old generation still readable"
    );
    let report = world.recover_twice().await;
    assert_eq!(report.rolled_back, 1, "{report:?}");
    assert_eq!(report.txns[0].state, TxnState::Verify);
    assert_eq!(world.get_full(KEY).await.unwrap(), old);
    assert_eq!(world.file_row(KEY).unwrap().generation, 1);
    world.check_recovery_clean();
    world.check_invariants().await;

    // The aborted gen2 chunk is unreferenced and GC collects only it.
    let now = now_real_ms();
    assert_eq!(world.gc_mark(now).await.candidates, 1);
    let swept = world.gc_sweep(now, 0).await;
    assert_eq!(swept.swept_chunks, 1, "{swept:?}");
    assert_eq!(world.get_full(KEY).await.unwrap(), old);
    world.check_invariants().await;
}

#[tokio::test]
async fn put_crashed_after_manifest_before_head_rolls_back_and_orphan_manifest_is_swept() {
    let mut world = world("crash-manifest");
    let old = content(8, 500);
    let old_out = world.put_new(KEY, old.clone()).await;
    let old_rev = revision_etag(&old_out.revision);
    let new_data = content(9, 650);
    world
        .probe("a")
        .arm_put_before("/heads/", Wire::Unavailable);
    let failed = world
        .put_cond(KEY, new_data.clone(), WriteCondition::MatchEtag(old_rev))
        .await;
    assert!(
        matches!(failed, Err(StorageError::Unavailable { .. })),
        "{failed:?}"
    );
    assert_eq!(open_txn_states(&world), vec!["commit"]);
    let head = control_head(&world, KEY).await.unwrap();
    assert_eq!(head.0.generation, 1, "the head never moved");
    let file_ref = FileRef::of_key(KEY);
    let manifest_v2 = world.plane().manifest_key(&file_ref, 2);
    assert!(
        world.fake_member("a").object(&manifest_v2).is_some(),
        "the manifest landed before the head was refused"
    );

    world.crash();
    world.mount();
    assert_eq!(world.get_full(KEY).await.unwrap(), old);
    let report = world.recover_twice().await;
    assert_eq!(report.rolled_back, 1, "{report:?}");
    assert_eq!(world.get_full(KEY).await.unwrap(), old);
    assert_eq!(control_head(&world, KEY).await.unwrap().0.generation, 1);
    let txn_id = txn_id_of(&world);
    let record = world
        .plane()
        .read_txn(&txn_id, token())
        .await
        .unwrap()
        .expect("the control record exists");
    assert_eq!(record.0.state, TxnState::Aborted);
    world.check_recovery_clean();
    world.check_invariants().await;

    // The gen2 manifest is owned by nothing (the transaction row is aborted,
    // the generation row absent) and goes away after the grace.
    let fresh = world.gc_orphans(now_real_ms(), now_real_ms()).await;
    assert_eq!(fresh, (0, 0), "fresh objects stay: {fresh:?}");
    let swept = world.gc_orphans(now_real_ms(), 0).await;
    assert_eq!(swept.0, 1, "one orphan manifest swept: {swept:?}");
    assert!(world.fake_member("a").object(&manifest_v2).is_none());
    let manifest_v1 = world.plane().manifest_key(&file_ref, 1);
    assert!(
        world.fake_member("a").object(&manifest_v1).is_some(),
        "the referenced generation-1 manifest must not be touched"
    );
    world.check_invariants().await;
}

#[tokio::test]
async fn head_published_before_the_crash_rolls_the_local_commit_forward() {
    let mut world = world("crash-roll-forward");
    let old = content(10, 520);
    let old_out = world.put_new(KEY, old.clone()).await;
    let old_rev = revision_etag(&old_out.revision);
    let old_sha = world.file_row(KEY).unwrap().manifest_sha256.unwrap();
    let new_data = content(11, 910);
    // The head PUT lands upstream and the answer is lost: publish returns a
    // transport error without aborting, leaving the transaction at `commit`.
    world.probe("a").arm_put_after("/heads/", Wire::Unavailable);
    let failed = world
        .put_cond(KEY, new_data.clone(), WriteCondition::MatchEtag(old_rev))
        .await;
    assert!(
        matches!(failed, Err(StorageError::Unavailable { .. })),
        "{failed:?}"
    );
    assert_eq!(open_txn_states(&world), vec!["commit"]);
    assert_eq!(
        world.file_row(KEY).unwrap().generation,
        1,
        "local side still at base"
    );
    let head = control_head(&world, KEY).await.unwrap();
    assert_eq!(
        head.0.generation, 2,
        "the head is already at the new generation"
    );

    world.crash();
    world.mount();
    // Before recovery the old generation is what the local catalog serves.
    assert_eq!(world.get_full(KEY).await.unwrap(), old);
    let report = world.recover_twice().await;
    assert_eq!(report.rolled_forward, 1, "{report:?}");
    assert_eq!(
        report.txns[0].outcome,
        s3drive_transaction::TxnRecoveryOutcome::RolledForward
    );
    assert!(
        report.changes >= 1,
        "the roll-forward is a change: {report:?}"
    );
    assert_eq!(world.get_full(KEY).await.unwrap(), new_data);
    let row = world.file_row(KEY).unwrap();
    assert_eq!(row.generation, 2);
    assert_eq!(row.state, FileState::Live);
    assert_eq!(control_head(&world, KEY).await.unwrap().0.generation, 2);
    let record = world
        .plane()
        .read_txn(&txn_id_of(&world), token())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.0.state, TxnState::Complete);
    let journal = world.plane().journal_since(0, token()).await.unwrap();
    assert_eq!(
        journal.len(),
        2,
        "one FileCommit per generation: {journal:?}"
    );
    // The old generation's manifest and refs are intact for snapshots/GC.
    let file_ref = FileRef::of_key(KEY);
    let old_manifest = world
        .plane()
        .get_manifest(&file_ref, 1, &old_sha, token())
        .await
        .unwrap();
    assert_eq!(old_manifest.generation, 1);
    assert!(!world.refs(KEY, 1).is_empty());
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn a_lost_answer_on_the_head_put_is_adopted_not_treated_as_a_conflict() {
    let world = world("crash-head-412");
    let old = content(12, 400);
    let old_out = world.put_new(KEY, old.clone()).await;
    let old_rev = revision_etag(&old_out.revision);
    // The head is stored and the member answers 412 on the lost answer; the
    // control plane reads the head back and adopts it.
    world
        .probe("a")
        .arm_put_after("/heads/", Wire::PreconditionFailed);
    let new_data = content(13, 700);
    let out = world
        .put_cond(KEY, new_data.clone(), WriteCondition::MatchEtag(old_rev))
        .await
        .unwrap_or_else(|error| panic!("lost answer must be adopted, got {error:?}"));
    assert_eq!(world.get_full(KEY).await.unwrap(), new_data);
    assert_eq!(world.file_row(KEY).unwrap().generation, 2);
    assert_eq!(control_head(&world, KEY).await.unwrap().0.generation, 2);
    assert_eq!(out.size, new_data.len() as u64);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn a_foreign_head_at_the_new_generation_is_a_lost_conflict() {
    let mut world = world("crash-conflict-lost");
    let old = content(14, 480);
    let old_out = world.put_new(KEY, old.clone()).await;
    let old_rev = revision_etag(&old_out.revision);
    let new_data = content(15, 560);
    // Stop before the head is written: local txn at commit, our manifest on
    // the control member, head still at generation 1.
    world
        .probe("a")
        .arm_put_before("/heads/", Wire::Unavailable);
    let failed = world
        .put_cond(KEY, new_data.clone(), WriteCondition::MatchEtag(old_rev))
        .await;
    assert!(
        matches!(failed, Err(StorageError::Unavailable { .. })),
        "{failed:?}"
    );
    assert_eq!(open_txn_states(&world), vec!["commit"]);

    // Another writer got there first: a valid head record for generation 2
    // naming a different manifest.
    world.crash();
    world.mount();
    let file_ref = FileRef::of_key(KEY);
    let head_key = world.plane().head_key(&file_ref);
    let manifest_key_v2 = world.plane().manifest_key(&file_ref, 2);
    let foreign_sha = "ab".repeat(32);
    let foreign = HeadRecord {
        format: HEAD_FORMAT_VERSION,
        epoch: world.plane().epoch().to_owned(),
        file_ref,
        generation: 2,
        manifest_key: manifest_key_v2,
        manifest_sha256: foreign_sha.clone(),
        size: new_data.len() as u64,
        chunk_size: CHUNK_SIZE,
        deleted: false,
        committed_at_ms: i64::try_from(now_real_ms()).unwrap(),
    };
    let foreign_json = foreign.to_json().unwrap();
    world
        .fake_member("a")
        .put_external(&head_key, &foreign_json);

    let report = world.recover_twice().await;
    assert_eq!(report.conflicts_lost, 1, "{report:?}");
    assert_eq!(
        report.txns[0].outcome,
        s3drive_transaction::TxnRecoveryOutcome::ConflictLost
    );
    assert_eq!(
        world.file_row(KEY).unwrap().generation,
        1,
        "local stayed at base"
    );
    assert_eq!(world.get_full(KEY).await.unwrap(), old);
    let head = control_head(&world, KEY).await.unwrap();
    assert_eq!(head.0.manifest_sha256, foreign_sha);
    assert_eq!(world.count_open_txns(), 0);
    world.check_local_invariants();
    world.check_recovery_clean();
}

#[tokio::test]
async fn an_unreachable_head_leaves_the_transaction_pending_until_a_later_pass() {
    let mut world = world("crash-head-pending");
    let old = content(16, 420);
    let old_out = world.put_new(KEY, old.clone()).await;
    let old_rev = revision_etag(&old_out.revision);
    let new_data = content(17, 640);
    world.probe("a").arm_put_after("/heads/", Wire::Unavailable);
    let failed = world
        .put_cond(KEY, new_data.clone(), WriteCondition::MatchEtag(old_rev))
        .await;
    assert!(
        matches!(failed, Err(StorageError::Unavailable { .. })),
        "{failed:?}"
    );
    world.crash();
    world.mount();

    world
        .probe("a")
        .arm_read_before("/heads/", Wire::Unavailable);
    let now = now_real_ms() + 120_000;
    let first = world.recover_stale(now, now - 60_000).await;
    assert_eq!(first.left_pending, 1, "{first:?}");
    assert_eq!(
        first.txns[0].outcome,
        s3drive_transaction::TxnRecoveryOutcome::LeftPending
    );
    assert_eq!(first.changes, 0);
    world
        .probe("a")
        .arm_read_before("/heads/", Wire::Unavailable);
    let second = world.recover_stale(now, now - 60_000).await;
    assert_eq!(
        second.left_pending, 1,
        "still unreachable, still pending: {second:?}"
    );
    assert_eq!(open_txn_states(&world), vec!["commit"]);
    assert_eq!(world.get_full(KEY).await.unwrap(), old);

    world.probe("a").clear();
    let settled = world.recover_twice().await;
    assert_eq!(settled.rolled_forward, 1, "{settled:?}");
    assert_eq!(world.get_full(KEY).await.unwrap(), new_data);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn a_local_complete_with_the_control_plane_behind_catches_up_on_recovery() {
    let mut world = world("crash-control-behind");
    // Let the five transaction-record writes of a put (prepare, generate,
    // upload, verify, commit) through and fail the sixth (complete); fail the
    // journal append too.
    world
        .probe("a")
        .arm_put_nth_before("/transactions/", 5, Wire::Unavailable);
    world
        .probe("a")
        .arm_put_before("/journal/", Wire::Unavailable);
    let data = content(18, 555);
    let out = world.put_new(KEY, data.clone()).await;
    assert_eq!(out.size, data.len() as u64);
    assert!(
        world.store().journal_behind() >= 1,
        "the put stands but the control journal is owed"
    );
    assert!(
        world
            .plane()
            .journal_since(0, token())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(world.file_row(KEY).unwrap().generation, 1);

    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert!(
        report.changes > 0,
        "recovery must settle the record and owe: {report:?}"
    );
    let journal = world.plane().journal_since(0, token()).await.unwrap();
    assert_eq!(
        journal.len(),
        1,
        "the file-commit record was appended: {journal:?}"
    );
    let record = world
        .plane()
        .read_txn(&txn_id_of(&world), token())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.0.state, TxnState::Complete);
    assert_eq!(world.get_full(KEY).await.unwrap(), data);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn delete_crashed_after_the_deleted_head_landed_applies_the_tombstone() {
    let mut world = world("crash-delete-head");
    let old = content(19, 610);
    let out = world.put_new(KEY, old.clone()).await;
    let rev = revision_etag(&out.revision);
    world.probe("a").arm_put_after("/heads/", Wire::Unavailable);
    let failed = world
        .delete_cond(KEY, ReadCondition::new(Some(rev), None))
        .await;
    assert!(
        matches!(failed, Err(StorageError::Unavailable { .. })),
        "{failed:?}"
    );
    assert_eq!(open_txn_states(&world), vec!["commit"]);
    assert_eq!(
        world.file_row(KEY).unwrap().state,
        FileState::Live,
        "tombstone not written"
    );
    let head = control_head(&world, KEY).await.unwrap();
    assert!(
        head.0.deleted && head.0.generation == 2,
        "the deleted head landed"
    );

    world.crash();
    world.mount();
    assert_eq!(
        world.get_full(KEY).await.unwrap(),
        old,
        "before recovery the local catalog still serves the live row"
    );
    let report = world.recover_twice().await;
    assert_eq!(report.rolled_forward, 1, "{report:?}");
    assert_eq!(world.file_row(KEY).unwrap().state, FileState::Deleted);
    assert_eq!(world.file_row(KEY).unwrap().generation, 2);
    assert!(matches!(
        world.get_full(KEY).await,
        Err(StorageError::NotFound { .. })
    ));
    assert!(matches!(
        world.head_meta(KEY).await,
        Err(StorageError::NotFound { .. })
    ));
    let journal = world.plane().journal_since(0, token()).await.unwrap();
    let last = journal.last().expect("delete journal record");
    assert_eq!(last.kind, s3drive_transaction::JournalKind::FileDelete);
    let record = world
        .plane()
        .read_txn(&txn_id_of(&world), token())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.0.state, TxnState::Complete);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn delete_crashed_before_the_deleted_head_rolls_back_cleanly() {
    let mut world = world("crash-delete-rollback");
    let old = content(20, 430);
    let out = world.put_new(KEY, old.clone()).await;
    let rev = revision_etag(&out.revision);
    world
        .probe("a")
        .arm_put_before("/heads/", Wire::Unavailable);
    let failed = world
        .delete_cond(KEY, ReadCondition::new(Some(rev), None))
        .await;
    assert!(
        matches!(failed, Err(StorageError::Unavailable { .. })),
        "{failed:?}"
    );
    assert_eq!(open_txn_states(&world), vec!["commit"]);

    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(report.rolled_back, 1, "{report:?}");
    assert_eq!(world.file_row(KEY).unwrap().state, FileState::Live);
    assert_eq!(world.get_full(KEY).await.unwrap(), old);
    let head = control_head(&world, KEY).await.unwrap();
    assert!(!head.0.deleted && head.0.generation == 1);
    let record = world
        .plane()
        .read_txn(&txn_id_of(&world), token())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.0.state, TxnState::Aborted);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn a_locally_tombstoned_delete_republishes_its_deleted_head_on_recovery() {
    let mut world = world("crash-delete-tombstone");
    let old = content(21, 470);
    let out = world.put_new(KEY, old.clone()).await;
    let rev = revision_etag(&out.revision);
    let head_etag = control_head(&world, KEY).await.unwrap().1;
    // Crash before the deleted head is published: txn at commit, local live,
    // head live.
    world
        .probe("a")
        .arm_put_before("/heads/", Wire::Unavailable);
    let failed = world
        .delete_cond(KEY, ReadCondition::new(Some(rev), None))
        .await;
    assert!(
        matches!(failed, Err(StorageError::Unavailable { .. })),
        "{failed:?}"
    );
    // A crash right after the local tombstone: write it by hand (the delete
    // path writes it after the head, so the window exists only when head and
    // tombstone land out of the ordinary order).
    let head_etag_text = head_etag.as_str().to_owned();
    world.write(|tx| -> Result<(), s3drive_catalog::pool::FilesError> {
        tombstone_file(
            tx,
            FileTombstone {
                file_key: KEY.to_owned(),
                base_generation: 1,
                head_etag: Some(head_etag_text),
                now_ms: now_real_ms(),
            },
        )?;
        Ok(())
    });

    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(report.rolled_forward, 1, "{report:?}");
    let head = control_head(&world, KEY).await.unwrap();
    assert!(head.0.deleted, "the deleted head was re-published");
    assert_eq!(head.0.generation, 2);
    assert_eq!(world.file_row(KEY).unwrap().state, FileState::Deleted);
    assert!(matches!(
        world.get_full(KEY).await,
        Err(StorageError::NotFound { .. })
    ));
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn copy_crashed_before_the_manifest_rolls_back_without_touching_the_source() {
    let mut world = world("crash-copy");
    let source_data = content(22, 590);
    world.put_new(KEY, source_data.clone()).await;
    world
        .probe("a")
        .arm_put_before("/manifests/", Wire::Unavailable);
    let failed = world
        .copy_cond(
            KEY,
            KEY2,
            ReadCondition::unconditional(),
            WriteCondition::CreateNew,
        )
        .await;
    assert!(
        matches!(failed, Err(StorageError::Unavailable { .. })),
        "{failed:?}"
    );
    assert_eq!(open_txn_states(&world), vec!["verify"]);
    assert!(world.file_row(KEY2).is_none());

    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(report.rolled_back, 1, "{report:?}");
    assert!(world.file_row(KEY2).is_none());
    assert!(control_head(&world, KEY2).await.is_none());
    assert_eq!(world.get_full(KEY).await.unwrap(), source_data);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn copy_crashed_after_its_head_landed_rolls_forward_without_moving_bytes() {
    let mut world = world("crash-copy-head");
    let source_data = content(23, 610);
    world.put_new(KEY, source_data.clone()).await;
    let objects_before = world.all_data_object_count().await;
    world.probe("a").arm_put_after("/heads/", Wire::Unavailable);
    let failed = world
        .copy_cond(
            KEY,
            KEY2,
            ReadCondition::unconditional(),
            WriteCondition::CreateNew,
        )
        .await;
    assert!(
        matches!(failed, Err(StorageError::Unavailable { .. })),
        "{failed:?}"
    );
    assert!(world.file_row(KEY2).is_none());
    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(report.rolled_forward, 1, "{report:?}");
    assert_eq!(world.get_full(KEY2).await.unwrap(), source_data);
    assert_eq!(world.get_full(KEY).await.unwrap(), source_data);
    let objects_after = world.all_data_object_count().await;
    assert_eq!(
        objects_after, objects_before,
        "copy clones refs, it must not upload pieces"
    );
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn zero_byte_overwrite_and_truncate_survive_a_crash_at_the_head() {
    let mut world = world("crash-zero-truncate");
    // zero-byte put: a generation with no chunks at all.
    let empty = world.put_new(KEY, Vec::new()).await;
    assert_eq!(empty.size, 0);
    assert_eq!(world.get_full(KEY).await.unwrap(), Vec::<u8>::new());
    assert_eq!(world.refs(KEY, 1).len(), 0);
    world.crash();
    world.mount();
    assert_eq!(world.recover_twice().await.changes, 0);
    world.check_invariants().await;

    // empty -> data, crashing after the head lands.
    let data = content(24, 333);
    let rev = revision_etag(&empty.revision);
    world.probe("a").arm_put_after("/heads/", Wire::Unavailable);
    let failed = world
        .put_cond(KEY, data.clone(), WriteCondition::MatchEtag(rev))
        .await;
    assert!(
        matches!(failed, Err(StorageError::Unavailable { .. })),
        "{failed:?}"
    );
    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(report.rolled_forward, 1, "{report:?}");
    assert_eq!(world.get_full(KEY).await.unwrap(), data);

    // data -> zero bytes (truncate), crashing after the head lands.
    let rev = current_etag(&world, KEY);
    world.probe("a").arm_put_after("/heads/", Wire::Unavailable);
    let failed = world
        .put_cond(KEY, Vec::new(), WriteCondition::MatchEtag(rev))
        .await;
    assert!(
        matches!(failed, Err(StorageError::Unavailable { .. })),
        "{failed:?}"
    );
    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(report.rolled_forward, 1, "{report:?}");
    assert_eq!(world.get_full(KEY).await.unwrap(), Vec::<u8>::new());
    assert_eq!(world.head_meta(KEY).await.unwrap().size, 0);
    world.check_recovery_clean();
    world.check_invariants().await;

    // The data chunk from generation 2 is unreferenced now; GC takes it.
    let now = now_real_ms();
    assert_eq!(world.gc_mark(now).await.candidates, 1);
    let swept = world.gc_sweep(now, 0).await;
    assert_eq!(swept.swept_chunks, 1, "{swept:?}");
    for row in world.capacity_rows() {
        assert_eq!(row.indexed_used, 0);
    }
    world.check_invariants().await;
}
