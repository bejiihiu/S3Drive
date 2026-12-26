//! GC crash, partial-delete, re-check, grace and pin tests (§5.8) driven
//! through the real `s3drive-gc` over the chunk store's deleter.

use super::crash_intents::{TestErr, dead_raw_chunk, indexed_total};
use super::*;
use s3drive_chunk::ChunkPolicy;
use s3drive_storage::StorageError;

#[tokio::test]
async fn gc_sweep_crashed_after_the_piece_delete_resumes_on_recovery_and_the_next_sweep() {
    let mut world = world("gc-crash-sweep");
    let old = content(60, 900);
    let new = content(61, 950);
    let dead = dead_raw_chunk(&world, old.clone(), new.clone()).await;
    let now = now_real_ms();
    assert_eq!(world.gc_mark(now).await.candidates, 1);

    // The sweep writes the delete intent, the member deletes the object and the
    // process dies before the catalog confirmation.
    world.probe(&dead.member).arm(
        Some(WireMethod::Delete),
        Some(&dead.physical),
        0,
        Effect::HangAfter,
    );
    let parked = drop_after(Duration::from_millis(80), world.gc_sweep(now, 0)).await;
    assert!(
        parked.is_none(),
        "the sweep must be parked in the member delete"
    );
    assert!(
        world
            .fake_member(&dead.member)
            .object(&dead.physical)
            .is_none()
    );
    assert_eq!(
        world.pieces_of(&dead.chunk_hex).len(),
        1,
        "row not confirmed yet"
    );
    assert_eq!(indexed_total(&world), (old.len() + new.len()) as u64);
    assert_eq!(
        world.read(s3drive_catalog::pool::gc::gc_candidates).len(),
        1
    );
    assert_eq!(
        world.count_open_intents(),
        1,
        "the sweep's delete intent stays open"
    );

    world.crash();
    world.mount();
    // Recovery settles the delete intent (source absent -> confirmed) and the
    // candidate + chunk row are left for the next sweep.
    let report = world.recover_twice().await;
    assert_eq!(report.intents.len(), 1, "{report:?}");
    assert_eq!(
        report.intents[0].op,
        Some(s3drive_catalog::pool::PieceOp::DeletePiece)
    );
    assert_eq!(
        report.intents[0].outcome,
        s3drive_transaction::IntentRecoveryOutcome::Settled
    );
    assert_eq!(world.pieces_of(&dead.chunk_hex).len(), 0);
    assert_eq!(indexed_total(&world), new.len() as u64);
    assert!(
        world.chunk(&dead.chunk_hex).is_some(),
        "chunk row waits for the sweep"
    );
    assert_eq!(
        world.read(s3drive_catalog::pool::gc::gc_candidates).len(),
        1
    );

    let finished = world.gc_sweep(due_now(), 0).await;
    assert_eq!(finished.swept_chunks, 1, "{finished:?}");
    assert_eq!(finished.bytes_freed, old.len() as u64);
    assert_eq!(finished.swept_pieces, 0, "the piece row went with recovery");
    assert!(world.chunk(&dead.chunk_hex).is_none());
    assert_eq!(world.gc_mark(due_now()).await.candidates, 0);
    assert_eq!(world.get_full(KEY).await.unwrap(), new);
    world.check_recovery_clean();
    world.check_invariants().await;
    let again = world.gc_sweep(due_now(), 0).await;
    assert_eq!(
        again,
        s3drive_gc::GcReport::default(),
        "a second sweep changes nothing"
    );
}

#[tokio::test]
async fn gc_partial_ec_sweep_defers_and_finishes_on_the_next_sweep() {
    let world = ec_world("gc-ec-partial");
    let old = content(62, 1500);
    let new = content(63, 1600);
    let out = world.put_new(KEY, old.clone()).await;
    let rev = revision_etag(&out.revision);
    world
        .put_cond(KEY, new.clone(), WriteCondition::MatchEtag(rev))
        .await
        .unwrap();
    let dead_hex = world.refs(KEY, 1)[0].chunk_id.as_str().to_owned();
    let dead_chunk = world.chunk(&dead_hex).unwrap();
    let old_shard = u64::from(s3drive_capacity::shard_size_for(dead_chunk.size));
    let new_shard = u64::from(s3drive_capacity::shard_size_for(new.len() as u64));
    let pieces = world.pieces_of(&dead_hex);
    assert_eq!(pieces.len(), 6);
    let offline_piece = pieces.iter().find(|p| p.piece_index == 2).unwrap().clone();
    let now = now_real_ms();
    assert_eq!(world.gc_mark(now).await.candidates, 1);
    world
        .probe(&offline_piece.member_id)
        .arm_delete_before(&offline_piece.physical_key, Wire::Unavailable);

    let first = world.gc_sweep(now, 0).await;
    assert_eq!(first.swept_chunks, 0, "{first:?}");
    assert!(first.deferred >= 1, "{first:?}");
    assert!(
        first.swept_pieces >= 1,
        "some shards go before the offline one: {first:?}"
    );
    assert!(
        world.chunk(&dead_hex).is_some(),
        "the chunk row waits for the last shard"
    );
    let remaining = world.pieces_of(&dead_hex).len();
    assert!(
        (1..6).contains(&remaining),
        "partial EC delete leaves shards: {remaining}"
    );
    assert_eq!(
        indexed_total(&world),
        6 * new_shard + remaining as u64 * old_shard
    );
    assert!(
        world
            .fake_member(&offline_piece.member_id)
            .object(&offline_piece.physical_key)
            .is_some()
    );
    assert!(world.gc_mark(now).await.candidates >= 1);

    world.probe(&offline_piece.member_id).clear();
    let second = world.gc_sweep(now, 0).await;
    assert_eq!(second.swept_chunks, 1, "{second:?}");
    assert_eq!(second.swept_pieces, remaining as u64, "{second:?}");
    assert!(world.chunk(&dead_hex).is_none());
    assert_eq!(indexed_total(&world), 6 * new_shard);
    assert_eq!(world.get_full(KEY).await.unwrap(), new);
    // The deferred intent was reused and committed, not left open.
    assert_eq!(
        world.count_open_intents(),
        0,
        "the deferred delete intent settled"
    );
    world.check_invariants().await;
}

#[tokio::test]
async fn gc_recheck_protects_a_chunk_that_became_reachable_again() {
    let policy = ChunkPolicy {
        dedup: true,
        ..chunk_policy()
    };
    let world = ChunkWorld::with_policy(
        "gc-recheck",
        &[("a", "d1"), ("b", "d2"), ("c", "d3")],
        policy,
    );
    let a = content(64, 700);
    let b = content(65, 750);
    let out = world.put_new(KEY, a.clone()).await;
    let rev = revision_etag(&out.revision);
    world
        .put_cond(KEY, b.clone(), WriteCondition::MatchEtag(rev))
        .await
        .unwrap();
    let dead_hex = world.refs(KEY, 1)[0].chunk_id.as_str().to_owned();
    let now = now_real_ms();
    assert_eq!(world.gc_mark(now).await.candidates, 1);

    // Between mark and sweep the same content lands in another file: dedup
    // reuses the very chunk that was a candidate.
    world.put_new(KEY2, a.clone()).await;
    assert_eq!(world.refs(KEY2, 1)[0].chunk_id.as_str(), dead_hex);
    let report = world.gc_sweep(now, 0).await;
    assert_eq!(report.protected_again, 1, "{report:?}");
    assert_eq!(report.swept_chunks, 0, "{report:?}");
    assert_eq!(report.swept_pieces, 0, "{report:?}");
    assert!(world.chunk(&dead_hex).is_some());
    assert_eq!(world.get_full(KEY2).await.unwrap(), a);
    assert_eq!(world.get_full(KEY).await.unwrap(), b);
    assert_eq!(
        world.read(s3drive_catalog::pool::gc::gc_candidates).len(),
        0,
        "the candidate is unmarked"
    );
    world.check_invariants().await;

    // Deleting the second file drops the last reference: now it is collectable.
    world
        .delete_cond(
            KEY2,
            ReadCondition::new(Some(current_etag(&world, KEY2)), None),
        )
        .await
        .unwrap();
    let later = now_real_ms();
    assert_eq!(world.gc_mark(later).await.candidates, 1);
    let swept = world.gc_sweep(later, 0).await;
    assert_eq!(swept.swept_chunks, 1, "{swept:?}");
    assert!(world.chunk(&dead_hex).is_none());
    assert_eq!(world.get_full(KEY).await.unwrap(), b);
    world.check_invariants().await;
}

#[tokio::test]
async fn gc_keeps_a_chunk_pinned_by_a_snapshot_and_collects_it_after_snapshot_delete() {
    let world = world("gc-snapshot-pin");
    let a = content(66, 640);
    let b = content(67, 680);
    world.put_new(KEY, a.clone()).await;
    let sha1 = world.file_row(KEY).unwrap().manifest_sha256.unwrap();
    let rev = current_etag(&world, KEY);
    world
        .put_cond(KEY, b.clone(), WriteCondition::MatchEtag(rev))
        .await
        .unwrap();
    let dead_hex = world.refs(KEY, 1)[0].chunk_id.as_str().to_owned();
    let now = now_real_ms();

    world.write(|tx| -> Result<(), TestErr> {
        let snapshots = s3drive_catalog::pool::snapshots::NewSnapshot {
            id: "snap-1".to_owned(),
            name: None,
            record_key: ".s3drive/chunks/snapshots/snap-1.json".to_owned(),
        };
        s3drive_catalog::pool::snapshots::create_snapshot(tx, snapshots, now)
            .map_err(|e| TestErr(e.to_string()))?;
        s3drive_catalog::pool::snapshots::snapshot_add_ref(
            tx,
            "snap-1",
            s3drive_catalog::pool::snapshots::NewSnapshotRef {
                file_key: KEY.to_owned(),
                generation: 1,
                manifest_sha256: sha1,
            },
        )
        .map_err(|e| TestErr(e.to_string()))?;
        Ok(())
    });

    assert_eq!(
        world.gc_mark(now).await.candidates,
        0,
        "an active snapshot pins gen 1"
    );
    assert_eq!(world.gc_sweep(now, 0).await.swept_chunks, 0);
    assert!(world.chunk(&dead_hex).is_some());

    world.write(|tx| -> Result<(), TestErr> {
        s3drive_catalog::pool::snapshots::snapshot_mark_deleting(tx, "snap-1")
            .map_err(|e| TestErr(e.to_string()))?;
        s3drive_catalog::pool::snapshots::snapshot_delete(tx, "snap-1")
            .map_err(|e| TestErr(e.to_string()))?;
        Ok(())
    });
    assert_eq!(world.gc_mark(now).await.candidates, 1, "the pin is gone");
    let swept = world.gc_sweep(now, 0).await;
    assert_eq!(swept.swept_chunks, 1, "{swept:?}");
    assert!(world.chunk(&dead_hex).is_none());
    assert_eq!(world.get_full(KEY).await.unwrap(), b);
    world.check_invariants().await;
}

#[tokio::test]
async fn gc_sweep_rechecks_a_snapshot_created_between_mark_and_sweep() {
    let world = world("gc-snapshot-race");
    let a = content(72, 650);
    let b = content(73, 690);
    world.put_new(KEY, a.clone()).await;
    let sha1 = world.file_row(KEY).unwrap().manifest_sha256.unwrap();
    let rev = current_etag(&world, KEY);
    world
        .put_cond(KEY, b.clone(), WriteCondition::MatchEtag(rev))
        .await
        .unwrap();
    let dead_hex = world.refs(KEY, 1)[0].chunk_id.as_str().to_owned();
    let now = now_real_ms();
    assert_eq!(world.gc_mark(now).await.candidates, 1);

    // A snapshot pins generation 1 after mark, before sweep: the re-check must
    // unmark the candidate and keep every shard.
    world.write(|tx| -> Result<(), TestErr> {
        let new = s3drive_catalog::pool::snapshots::NewSnapshot {
            id: "snap-race".to_owned(),
            name: None,
            record_key: ".s3drive/chunks/snapshots/snap-race.json".to_owned(),
        };
        s3drive_catalog::pool::snapshots::create_snapshot(tx, new, now)
            .map_err(|e| TestErr(e.to_string()))?;
        let reference = s3drive_catalog::pool::snapshots::NewSnapshotRef {
            file_key: KEY.to_owned(),
            generation: 1,
            manifest_sha256: sha1,
        };
        s3drive_catalog::pool::snapshots::snapshot_add_ref(tx, "snap-race", reference)
            .map_err(|e| TestErr(e.to_string()))?;
        Ok(())
    });
    let report = world.gc_sweep(now, 0).await;
    assert_eq!(report.protected_again, 1, "{report:?}");
    assert_eq!(report.swept_chunks, 0, "{report:?}");
    assert_eq!(report.swept_pieces, 0, "{report:?}");
    assert!(world.chunk(&dead_hex).is_some());
    assert_eq!(world.pieces_of(&dead_hex).len(), 1);
    assert_eq!(
        world.read(s3drive_catalog::pool::gc::gc_candidates).len(),
        0,
        "the candidate was unmarked by the re-check"
    );
    assert_eq!(world.get_full(KEY).await.unwrap(), b);
    world.check_invariants().await;
}

#[tokio::test]
async fn gc_grace_holds_a_fresh_candidate_until_it_is_due() {
    let world = world("gc-grace");
    let dead = dead_raw_chunk(&world, content(68, 620), content(69, 690)).await;
    let now = now_real_ms();
    assert_eq!(world.gc_mark(now).await.candidates, 1);
    let grace = 60_000;
    let early = world.gc_sweep(now + grace - 1, grace).await;
    assert_eq!(
        early.swept_chunks, 0,
        "one ms before the grace ends: {early:?}"
    );
    assert_eq!(early.deferred, 0, "{early:?}");
    assert!(world.chunk(&dead.chunk_hex).is_some());
    assert_eq!(
        world.read(s3drive_catalog::pool::gc::gc_candidates).len(),
        1
    );
    let due = world.gc_sweep(now + grace, grace).await;
    assert_eq!(due.swept_chunks, 1, "{due:?}");
    assert!(world.chunk(&dead.chunk_hex).is_none());
    assert_eq!(world.get_full(KEY).await.unwrap(), content(69, 690));
    world.check_invariants().await;
}

#[tokio::test]
async fn gc_never_deletes_a_referenced_chunk_or_one_pinned_by_an_open_upload() {
    let world = world("gc-pins");
    let data = content(70, 600);
    world.put_new(KEY, data.clone()).await;
    let now = now_real_ms();
    assert_eq!(
        world.gc_mark(now).await.candidates,
        0,
        "a live generation pins its chunk"
    );
    assert_eq!(world.gc_sweep(now, 0).await.swept_chunks, 0);
    assert_eq!(world.get_full(KEY).await.unwrap(), data);

    // A chunk finalized by an open multipart upload is pinned until the upload
    // is aborted; the file itself is not visible yet.
    let upload = world.create_upload(KEY2).await.unwrap().upload_id;
    world
        .upload_part(KEY2, &upload, 1, content(71, CHUNK_SIZE as usize))
        .await
        .unwrap();
    assert_eq!(world.count_chunk_rows(), 2);
    assert!(matches!(
        world.get_full(KEY2).await,
        Err(StorageError::NotFound { .. })
    ));
    assert_eq!(
        world.gc_mark(now).await.candidates,
        0,
        "an open upload pins its chunk"
    );
    assert_eq!(world.gc_sweep(now, 0).await.swept_chunks, 0);
    assert_eq!(world.count_chunk_rows(), 2);

    world.abort_upload(KEY2, &upload).await.unwrap();
    assert_eq!(
        world.gc_mark(now).await.candidates,
        1,
        "abort unpins the chunk"
    );
    let swept = world.gc_sweep(now, 0).await;
    assert_eq!(swept.swept_chunks, 1, "{swept:?}");
    assert_eq!(world.count_chunk_rows(), 1);
    assert_eq!(indexed_total(&world), data.len() as u64);
    assert_eq!(world.get_full(KEY).await.unwrap(), data);
    assert_eq!(world.count_reservations(), 0);
    world.check_recovery_clean();
    world.check_invariants().await;
}
