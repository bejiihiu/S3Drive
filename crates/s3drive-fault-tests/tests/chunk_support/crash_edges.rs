//! Extra chunk crash edges: the GENERATE crash point, tampered manifests, a
//! definite upload failure's abort, a lost put answer that leaves a failed
//! intent, and corrupt/short reads over a freshly recovered mirror.

use super::*;
use s3drive_catalog::pool::PieceRole;
use s3drive_catalog::pool::model::PieceOp;
use s3drive_chunk::ChunkError;
use s3drive_core::ByteRange;
use s3drive_storage::StorageError;

#[tokio::test]
async fn put_crashed_during_generate_rolls_back_and_aborts_the_control_record() {
    let mut world = world("crash-generate");
    // The first control transaction write (the PREPARE record) passes; the
    // second one (advance to GENERATE) hangs after the local row moved.
    world.probe("a").arm(
        Some(WireMethod::Put),
        Some("/transactions/"),
        1,
        Effect::HangBefore,
    );
    let data = content(90, 520);
    assert!(dies_mid_flight(world.put_cond(KEY, data.clone(), WriteCondition::CreateNew)).await);
    assert_eq!(open_txn_states(&world), vec!["generate"]);
    assert_eq!(world.count_chunk_rows(), 0);
    assert!(world.file_row(KEY).is_none());

    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(report.rolled_back, 1, "{report:?}");
    assert_eq!(report.txns[0].state, TxnState::Generate);
    assert_eq!(world.count_open_txns(), 0);
    assert!(world.file_row(KEY).is_none());
    assert!(control_head(&world, KEY).await.is_none());
    let record = world
        .plane()
        .read_txn(&txn_id_of(&world), token())
        .await
        .unwrap()
        .expect("the control record exists");
    assert_eq!(record.0.state, TxnState::Aborted);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn a_tampered_manifest_is_a_typed_refusal_and_keeps_the_transaction_at_commit() {
    let mut world = world("crash-tampered-manifest");
    let old = content(91, 480);
    let old_out = world.put_new(KEY, old.clone()).await;
    let old_rev = revision_etag(&old_out.revision);
    let new_data = content(92, 560);
    // Roll-forward crash state: head at generation 2, local row still at 1.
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

    let file_ref = FileRef::of_key(KEY);
    let manifest_key = world.plane().manifest_key(&file_ref, 2);
    let original = world
        .fake_member("a")
        .object(&manifest_key)
        .expect("the generation-2 manifest landed before the head")
        .to_vec();
    world
        .fake_member("a")
        .put_external(&manifest_key, b"tampered bytes, not a manifest");

    let now = now_real_ms() + 120_000;
    let refused = world
        .store()
        .recover(now, now - 60_000, token())
        .await
        .expect_err("a tampered manifest must be refused typed");
    assert!(
        matches!(refused, ChunkError::Control(_) | ChunkError::Txn(_)),
        "expected a typed control/transaction refusal, got {refused:?}"
    );
    // The transaction stays at commit (nothing was invented or aborted).
    assert_eq!(open_txn_states(&world), vec!["commit"]);
    assert_eq!(world.file_row(KEY).unwrap().generation, 1);
    assert_eq!(world.get_full(KEY).await.unwrap(), old);

    // Restoring the immutable bytes lets the next pass roll forward.
    world
        .fake_member("a")
        .put_external(&manifest_key, &original);
    let report = world.recover_twice().await;
    assert_eq!(report.rolled_forward, 1, "{report:?}");
    assert_eq!(world.get_full(KEY).await.unwrap(), new_data);
    assert_eq!(world.file_row(KEY).unwrap().generation, 2);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn a_definite_upload_failure_aborts_cleanly_without_leftovers() {
    let mut world = world("crash-definite-failure");
    // A definite refusal on the piece put: the writer knows nothing landed.
    world.hub_arm(
        Some(WireMethod::Put),
        Some("chunks/r/"),
        0,
        Effect::Before(Wire::InvalidRequest),
    );
    let data = content(93, 640);
    let failed = world
        .put_cond(KEY, data.clone(), WriteCondition::CreateNew)
        .await;
    assert!(
        matches!(failed, Err(StorageError::InvalidRequest(_))),
        "{failed:?}"
    );
    assert_eq!(open_txn_states(&world), Vec::<String>::new());
    assert_eq!(
        world.sql_count("SELECT COUNT(*) FROM chunk_transactions WHERE state = 'aborted'"),
        1
    );
    assert_eq!(world.count_reservations(), 0);
    assert_eq!(world.count_open_intents(), 0);
    assert_eq!(world.count_chunk_rows(), 0);
    assert_eq!(world.count_piece_rows(), 0);
    assert_eq!(world.all_data_object_count().await, 0);
    assert!(world.file_row(KEY).is_none());
    assert!(control_head(&world, KEY).await.is_none());

    world.crash();
    world.mount();
    assert_eq!(world.recover_twice().await.changes, 0);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn put_crashed_between_chunks_rolls_back_and_gc_collects_the_landed_chunk() {
    let mut world = world("crash-two-chunks");
    // The first chunk's piece put passes; the second chunk's put hangs before
    // landing anything.
    world.hub_arm(
        Some(WireMethod::Put),
        Some("chunks/r/"),
        1,
        Effect::HangBefore,
    );
    let data = content(97, CHUNK_SIZE as usize + 1000);
    assert!(dies_mid_flight(world.put_cond(KEY, data.clone(), WriteCondition::CreateNew)).await);
    assert_eq!(world.count_chunk_rows(), 2);
    assert_eq!(world.count_ready_zero_chunks(), 1);
    assert_eq!(world.count_piece_rows(), 1);
    assert_eq!(world.count_open_txns(), 1);
    assert_eq!(world.count_open_intents(), 1);
    assert_eq!(world.count_reservations(), 1);
    assert_eq!(world.all_data_object_count().await, 1);

    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(
        report.rolled_back, 2,
        "the pending intent + the txn: {report:?}"
    );
    assert_eq!(world.count_open_txns(), 0);
    assert_eq!(world.count_open_intents(), 0);
    assert_eq!(world.count_reservations(), 0);
    // The unready chunk with no pieces is gone; the ready first chunk stays
    // unreferenced for GC and the ledger counts its piece honestly.
    assert_eq!(world.count_ready_zero_chunks(), 0);
    assert_eq!(world.count_chunk_rows(), 1);
    let indexed: u64 = world
        .capacity_rows()
        .iter()
        .map(|row| row.indexed_used)
        .sum();
    assert_eq!(indexed, CHUNK_SIZE);
    assert!(world.file_row(KEY).is_none());
    assert!(control_head(&world, KEY).await.is_none());
    world.check_local_invariants();

    let now = now_real_ms();
    assert_eq!(world.gc_mark(now).await.candidates, 1);
    let swept = world.gc_sweep(now, 0).await;
    assert_eq!(swept.swept_chunks, 1, "{swept:?}");
    assert_eq!(swept.swept_pieces, 1, "{swept:?}");
    assert_eq!(world.count_chunk_rows(), 0);
    assert_eq!(world.count_piece_rows(), 0);
    let indexed: u64 = world
        .capacity_rows()
        .iter()
        .map(|row| row.indexed_used)
        .sum();
    assert_eq!(indexed, 0);
    assert_eq!(world.all_data_object_count().await, 0);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn a_lost_put_answer_leaves_a_failed_intent_and_recovery_adopts_it() {
    let mut world = world("crash-lost-put-answer");
    // The piece lands upstream and the member answers Unavailable: the writer
    // classifies it ambiguous and leaves the intent failed, the chunk row pinned.
    world.hub_arm(
        Some(WireMethod::Put),
        Some("chunks/r/"),
        0,
        Effect::After(Wire::Unavailable),
    );
    let data = content(94, 760);
    let failed = world
        .put_cond(KEY, data.clone(), WriteCondition::CreateNew)
        .await;
    assert!(
        matches!(failed, Err(StorageError::Unavailable { .. })),
        "{failed:?}"
    );
    assert_eq!(world.all_data_object_count().await, 1, "the bytes landed");
    assert_eq!(world.count_piece_rows(), 0);
    assert_eq!(world.count_reservations(), 0);
    assert_eq!(world.count_ready_zero_chunks(), 1);
    assert_eq!(world.count_open_intents(), 1);
    let seq = world.read(|conn| {
        let seq: i64 = conn.query_row(
            "SELECT seq FROM piece_journal WHERE state = 'failed'",
            [],
            |row| row.get(0),
        )?;
        Ok::<_, CatalogError>(seq as u64)
    });
    assert_eq!(
        world.read(|conn| piece_intent_at(conn, seq)).unwrap().state,
        PieceIntentState::Failed
    );
    assert_eq!(world.count_open_txns(), 0, "the put path aborted the txn");

    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(report.intents.len(), 1, "{report:?}");
    assert_eq!(report.intents[0].op, Some(PieceOp::WritePiece));
    assert!(
        matches!(
            report.intents[0].outcome,
            s3drive_transaction::IntentRecoveryOutcome::Adopted
                | s3drive_transaction::IntentRecoveryOutcome::Settled
        ),
        "{report:?}"
    );
    assert_eq!(
        world.read(|conn| piece_intent_at(conn, seq)).unwrap().state,
        PieceIntentState::Committed
    );
    assert_eq!(world.count_piece_rows(), 1);
    let indexed: u64 = world
        .capacity_rows()
        .iter()
        .map(|row| row.indexed_used)
        .sum();
    assert_eq!(indexed, data.len() as u64);
    assert_eq!(world.count_reservations(), 0);
    assert!(world.file_row(KEY).is_none());
    assert!(control_head(&world, KEY).await.is_none());
    world.check_local_invariants();

    // Unreferenced: GC takes the adopted piece and the unready chunk row.
    let now = now_real_ms();
    assert_eq!(world.gc_mark(now).await.candidates, 1);
    let swept = world.gc_sweep(now, 0).await;
    assert_eq!(swept.swept_chunks, 1, "{swept:?}");
    assert_eq!(swept.swept_pieces, 1, "{swept:?}");
    assert_eq!(world.count_chunk_rows(), 0);
    assert_eq!(world.all_data_object_count().await, 0);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn corrupt_and_short_reads_after_a_crash_fall_back_or_fail_closed() {
    let policy = ChunkPolicy {
        protection: Protection::Mirror2,
        ..chunk_policy()
    };
    let mut world =
        ChunkWorld::with_policy("crash-read-integrity", &[("a", "d1"), ("b", "d2")], policy);
    let data = content(95, 800);
    world.put_new(KEY, data.clone()).await;
    let chunk_hex = world.refs(KEY, 1)[0].chunk_id.as_str().to_owned();
    let pieces = world.pieces_of(&chunk_hex);
    assert_eq!(pieces.len(), 2, "mirror-2 writes two raw copies");
    let primary = pieces
        .iter()
        .find(|piece| piece.role == PieceRole::Primary)
        .unwrap()
        .member_id
        .clone();
    let replica = pieces
        .iter()
        .find(|piece| piece.role == PieceRole::Replica)
        .unwrap()
        .member_id
        .clone();
    assert_ne!(primary, replica);

    world.crash();
    world.mount();
    // One corrupt copy: the reader detects the digest mismatch and serves the
    // other copy.
    world.fake_member(&primary).set_corrupt_reads(true);
    assert_eq!(world.get_full(KEY).await.unwrap(), data);
    world.crash();
    world.mount();

    // Both copies corrupt: fail closed with a typed checksum mismatch.
    world.fake_member(&primary).set_corrupt_reads(true);
    world.fake_member(&replica).set_corrupt_reads(true);
    let refused = world.get_full(KEY).await;
    assert!(
        matches!(refused, Err(StorageError::ChecksumMismatch { .. })),
        "corrupt reads on every copy must fail closed: {refused:?}"
    );
    world.crash();
    world.mount();

    // Both copies truncated: also fail closed.
    world.fake_member(&primary).set_corrupt_reads(false);
    world.fake_member(&replica).set_corrupt_reads(false);
    world.fake_member(&primary).set_short_reads(true);
    world.fake_member(&replica).set_short_reads(true);
    let refused = world.get_full(KEY).await;
    assert!(
        matches!(refused, Err(StorageError::ChecksumMismatch { .. })),
        "short reads on every copy must fail closed: {refused:?}"
    );
    world.crash();
    world.mount();

    // Healthy again: the recovery left nothing pinned or half-written.
    world.fake_member(&primary).set_short_reads(false);
    world.fake_member(&replica).set_short_reads(false);
    assert_eq!(world.get_full(KEY).await.unwrap(), data);
    let range = world
        .get_range(KEY, ByteRange::from_start_len(10, 20).unwrap())
        .await
        .unwrap();
    assert_eq!(range.data.as_ref(), &data[10..30]);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn a_control_record_behind_a_rolled_back_generate_is_settled_on_recovery() {
    // Same crash point as the generate test, asserted through the control
    // record: recovery must abort the record the crashed pass left at PREPARE.
    let mut world = world("crash-generate-control");
    world.probe("a").arm(
        Some(WireMethod::Put),
        Some("/transactions/"),
        1,
        Effect::HangBefore,
    );
    let data = content(96, 500);
    assert!(dies_mid_flight(world.put_cond(KEY, data.clone(), WriteCondition::CreateNew)).await);
    let record_before = {
        let id = txn_id_of(&world);
        let record = world.plane().read_txn(&id, token()).await.unwrap().unwrap();
        record.0.state
    };
    assert_eq!(record_before, TxnState::Prepare);
    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert!(report.changes > 0, "{report:?}");
    let id = txn_id_of(&world);
    let record = world.plane().read_txn(&id, token()).await.unwrap().unwrap();
    assert_eq!(record.0.state, TxnState::Aborted);
}
