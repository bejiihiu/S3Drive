//! Multipart crash/resume tests (§5.3.4, §5.4): fresh open upload left for fs,
//! stale upload swept, resume after a crash with a finalized chunk, lost answer
//! on complete, repeated complete and abort after a crash.

use super::*;
use s3drive_catalog::pool::{CatalogError, UploadState};
use s3drive_core::WriteCondition;
use s3drive_storage::{ListPartsRequest, ListUploadsRequest, ObjectStore, StorageError};

async fn create(world: &ChunkWorld, key: &str) -> s3drive_core::UploadId {
    world.create_upload(key).await.unwrap().upload_id
}

fn txn_state_of_latest(world: &ChunkWorld) -> String {
    world.read(|conn| {
        let state: String = conn.query_row(
            "SELECT state FROM chunk_transactions ORDER BY created_at_ms DESC, id DESC LIMIT 1",
            [],
            |row| row.get(0),
        )?;
        Ok::<_, CatalogError>(state)
    })
}

#[tokio::test]
async fn multipart_crash_keeps_the_upload_open_for_fs_and_resumes_after_restart() {
    let mut world = world("mp-resume");
    let upload = create(&world, KEY).await;
    let part1 = content(80, 1 << 20);
    let out1 = world
        .upload_part(KEY, &upload, 1, part1.clone())
        .await
        .unwrap();
    assert!(world.spool_upload_dir(upload.as_str()).is_dir());
    world.crash();
    world.mount();

    // A fresh open upload is not stale: recovery leaves it for fs.
    let now = now_real_ms();
    let report = world.recover_stale(now, now.saturating_sub(60_000)).await;
    assert_eq!(report.left_for_fs, 1, "{report:?}");
    assert_eq!(report.changes, 0, "nothing settled for a fresh open upload");
    assert_eq!(world.count_open_uploads(), 1);
    assert_eq!(open_txn_states(&world), vec!["prepare"]);
    assert!(world.spool_upload_dir(upload.as_str()).is_dir());

    let listed = world
        .store()
        .list_parts(
            ListPartsRequest::new(storage_key(KEY), upload.clone()),
            token(),
        )
        .await
        .unwrap();
    assert_eq!(
        listed.parts.len(),
        1,
        "the accepted part survived the crash"
    );
    assert_eq!(listed.parts[0].etag.as_ref(), Some(&out1.etag));

    // Resending the consumed part is idempotent.
    let resent = world
        .upload_part(KEY, &upload, 1, part1.clone())
        .await
        .unwrap();
    assert_eq!(resent.etag, out1.etag, "resend returns the recorded etag");
    let part2 = content(81, 2000);
    let out2 = world
        .upload_part(KEY, &upload, 2, part2.clone())
        .await
        .unwrap();
    let done = world
        .complete_upload(
            KEY,
            &upload,
            &[
                (1, out1.etag.as_str().to_owned()),
                (2, out2.etag.as_str().to_owned()),
            ],
            WriteCondition::CreateNew,
        )
        .await
        .unwrap();
    let mut expected = part1.clone();
    expected.extend_from_slice(&part2);
    assert_eq!(done.size, Some(expected.len() as u64));
    assert_eq!(world.get_full(KEY).await.unwrap(), expected);
    assert_eq!(
        upload_state(&world, upload.as_str()),
        Some(UploadState::Completed)
    );
    assert!(!world.spool_upload_dir(upload.as_str()).exists());
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn multipart_stale_upload_is_swept_and_leaves_no_rows_or_spool() {
    let mut world = world("mp-stale");
    let upload = create(&world, KEY).await;
    world
        .upload_part(KEY, &upload, 1, content(82, 100))
        .await
        .unwrap();
    assert!(world.spool_upload_dir(upload.as_str()).is_dir());
    world.crash();
    world.mount();

    // The stale window covers the upload: recover tears it down before the
    // transaction matrix sees it.
    let report = world.recover_twice().await;
    assert_eq!(report.left_for_fs, 0, "{report:?}");
    assert_eq!(upload_state(&world, upload.as_str()), None);
    assert_eq!(world.count_open_uploads(), 0);
    assert!(!world.spool_upload_dir(upload.as_str()).exists());
    assert_eq!(txn_state_of_latest(&world), "aborted");
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn multipart_crash_after_a_finalized_chunk_resumes_and_completes() {
    let mut world = world("mp-chunk-resume");
    let upload = create(&world, KEY).await;
    let part1 = content(83, CHUNK_SIZE as usize);
    let out1 = world
        .upload_part(KEY, &upload, 1, part1.clone())
        .await
        .unwrap();
    assert_eq!(world.count_chunk_rows(), 1, "a full part finalized chunk 0");
    assert_eq!(world.all_data_object_count().await, 1);
    world.crash();
    world.mount();

    let now = now_real_ms();
    let report = world.recover_stale(now, now.saturating_sub(60_000)).await;
    assert_eq!(report.left_for_fs, 1, "{report:?}");
    assert_eq!(world.count_chunk_rows(), 1);
    assert_eq!(
        world.gc_mark(now).await.candidates,
        0,
        "an open upload pins its finalized chunk"
    );

    let part2 = content(84, 500);
    let out2 = world
        .upload_part(KEY, &upload, 2, part2.clone())
        .await
        .unwrap();
    let done = world
        .complete_upload(
            KEY,
            &upload,
            &[
                (1, out1.etag.as_str().to_owned()),
                (2, out2.etag.as_str().to_owned()),
            ],
            WriteCondition::CreateNew,
        )
        .await
        .unwrap();
    let mut expected = part1;
    expected.extend_from_slice(&part2);
    assert_eq!(done.size, Some(expected.len() as u64));
    assert_eq!(world.get_full(KEY).await.unwrap(), expected);
    assert_eq!(world.gc_mark(now_real_ms()).await.candidates, 0);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn multipart_complete_crashed_after_the_head_rolls_forward_on_recovery() {
    let mut world = world("mp-complete-crash");
    let upload = create(&world, KEY).await;
    let part1 = content(85, 600);
    let out1 = world
        .upload_part(KEY, &upload, 1, part1.clone())
        .await
        .unwrap();
    let part2 = content(86, 700);
    let out2 = world
        .upload_part(KEY, &upload, 2, part2.clone())
        .await
        .unwrap();
    world.probe("a").arm_put_after("/heads/", Wire::Unavailable);
    let failed = world
        .complete_upload(
            KEY,
            &upload,
            &[
                (1, out1.etag.as_str().to_owned()),
                (2, out2.etag.as_str().to_owned()),
            ],
            WriteCondition::CreateNew,
        )
        .await;
    assert!(
        matches!(failed, Err(StorageError::Unavailable { .. })),
        "{failed:?}"
    );
    assert_eq!(open_txn_states(&world), vec!["commit"]);
    assert!(
        world.file_row(KEY).is_none(),
        "local side not committed yet"
    );
    assert_eq!(control_head(&world, KEY).await.unwrap().0.generation, 1);
    assert_eq!(
        world.count_open_uploads(),
        0,
        "the failed complete forgot its upload"
    );
    assert!(!world.spool_upload_dir(upload.as_str()).exists());

    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(report.rolled_forward, 1, "{report:?}");
    let mut expected = part1;
    expected.extend_from_slice(&part2);
    assert_eq!(world.get_full(KEY).await.unwrap(), expected);
    assert_eq!(world.file_row(KEY).unwrap().generation, 1);
    assert_eq!(control_head(&world, KEY).await.unwrap().0.generation, 1);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn multipart_repeated_complete_returns_the_same_revision_even_in_the_lost_answer_window() {
    let world = world("mp-repeat-complete");
    let upload = create(&world, KEY).await;
    let data = content(87, 900);
    let out = world
        .upload_part(KEY, &upload, 1, data.clone())
        .await
        .unwrap();
    let etags = [(1, out.etag.as_str().to_owned())];
    let first = world
        .complete_upload(KEY, &upload, &etags, WriteCondition::CreateNew)
        .await
        .unwrap();
    assert_eq!(world.get_full(KEY).await.unwrap(), data);
    let second = world
        .complete_upload(KEY, &upload, &etags, WriteCondition::CreateNew)
        .await
        .unwrap();
    assert_eq!(second.revision.etag, first.revision.etag);
    assert_eq!(second.size, first.size);

    // The lost-answer window: publish committed the file but the upload row
    // is still open. A repeat complete finishes marking it instead of failing.
    world.write(|tx| -> Result<(), CatalogError> {
        tx.execute(
            "UPDATE chunk_uploads SET state = 'open' WHERE upload_id = ?1",
            rusqlite::params![upload.as_str()],
        )?;
        Ok(())
    });
    let third = world
        .complete_upload(KEY, &upload, &etags, WriteCondition::CreateNew)
        .await
        .unwrap();
    assert_eq!(third.revision.etag, first.revision.etag);
    assert_eq!(
        upload_state(&world, upload.as_str()),
        Some(UploadState::Completed)
    );
    assert_eq!(world.get_full(KEY).await.unwrap(), data);
    world.check_invariants().await;
}

#[tokio::test]
async fn multipart_ignores_a_stray_part_file_left_in_the_spool_by_a_crash() {
    let mut world = world("mp-stray-part");
    let upload = create(&world, KEY).await;
    let part1 = content(90, 700);
    let out1 = world
        .upload_part(KEY, &upload, 1, part1.clone())
        .await
        .unwrap();
    // A crash between writing a part file and recording its row leaves a file
    // nobody owns: complete must ignore it and the finished upload removes it.
    let stray = world.spool_upload_dir(upload.as_str()).join("00002.part");
    std::fs::write(&stray, b"junk left by a dead writer").unwrap();
    world.crash();
    world.mount();
    let now = now_real_ms();
    let report = world.recover_stale(now, now.saturating_sub(60_000)).await;
    assert_eq!(report.left_for_fs, 1, "{report:?}");

    let part2 = content(91, 400);
    let out2 = world
        .upload_part(KEY, &upload, 2, part2.clone())
        .await
        .unwrap();
    let done = world
        .complete_upload(
            KEY,
            &upload,
            &[
                (1, out1.etag.as_str().to_owned()),
                (2, out2.etag.as_str().to_owned()),
            ],
            WriteCondition::CreateNew,
        )
        .await
        .unwrap();
    let mut expected = part1;
    expected.extend_from_slice(&part2);
    assert_eq!(done.size, Some(expected.len() as u64));
    assert_eq!(world.get_full(KEY).await.unwrap(), expected);
    assert!(!world.spool_upload_dir(upload.as_str()).exists());
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn multipart_abort_cleans_up_even_when_the_control_member_is_down() {
    let mut world = world("mp-abort-control-down");
    let upload = create(&world, KEY).await;
    world
        .upload_part(KEY, &upload, 1, content(89, 1024))
        .await
        .unwrap();
    // The control member refuses every write: the local teardown must still
    // happen, and recovery later aborts the control record.
    world.probe("a").arm(
        Some(WireMethod::Put),
        Some("/transactions/"),
        0,
        Effect::Before(Wire::Unavailable),
    );
    world.abort_upload(KEY, &upload).await.unwrap();
    assert_eq!(world.count_open_uploads(), 0);
    assert!(!world.spool_upload_dir(upload.as_str()).exists());
    assert_eq!(open_txn_states(&world), Vec::<String>::new());
    assert_eq!(txn_state_of_latest(&world), "aborted");

    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert!(
        report.changes > 0,
        "the control record still needed settling: {report:?}"
    );
    let id = txn_id_of(&world);
    let record = world.plane().read_txn(&id, token()).await.unwrap().unwrap();
    assert_eq!(record.0.state, s3drive_transaction::TxnState::Aborted);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn multipart_abort_after_a_crash_cleans_up_and_is_idempotent() {
    let mut world = world("mp-abort-crash");
    let upload = create(&world, KEY).await;
    world
        .upload_part(KEY, &upload, 1, content(88, 4096))
        .await
        .unwrap();
    world.crash();
    world.mount();

    world.abort_upload(KEY, &upload).await.unwrap();
    assert_eq!(world.count_open_uploads(), 0);
    assert_eq!(upload_state(&world, upload.as_str()), None);
    assert!(!world.spool_upload_dir(upload.as_str()).exists());
    assert_eq!(open_txn_states(&world), Vec::<String>::new());
    assert_eq!(txn_state_of_latest(&world), "aborted");
    // Aborting again (unknown now) is Ok and listings stay empty.
    world.abort_upload(KEY, &upload).await.unwrap();
    let uploads = world
        .store()
        .list_uploads(ListUploadsRequest::default(), token())
        .await
        .unwrap();
    assert!(uploads.uploads.is_empty());
    assert!(matches!(
        world.get_full(KEY).await,
        Err(StorageError::NotFound { .. })
    ));
    world.check_recovery_clean();
    world.check_invariants().await;
}
