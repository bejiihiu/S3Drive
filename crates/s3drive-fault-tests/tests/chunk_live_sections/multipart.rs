use crate::chunk_live_support::*;
use crate::*;

use s3drive_core::{Etag, UploadId, WriteCondition};
use s3drive_manifest::Protection;
use s3drive_storage::StorageError;

// ---------------------------------------------------------------------------
// (c) multipart seam: out-of-order parts, resume across a fresh store, complete, abort
// ---------------------------------------------------------------------------

#[tokio::test]
async fn multipart_out_of_order_parts_resume_across_remount_complete_and_conflict() {
    let Some(env) = LiveEnv::load() else {
        return;
    };
    let mut world = LiveWorld::open(
        env,
        "multipart",
        &[("m0", "d0")],
        policy(Protection::Single),
        None,
    )
    .await;
    const KEY: &str = "mp/upload.bin";
    // part 1 (1.5 MiB) + part 2 (3 MiB) cross the 4 MiB chunk boundary; part 3
    // (2 MiB) leaves a 2.5 MiB tail for complete to finalize.
    let p1 = content(11, 3 * MIB / 2);
    let p2 = content(12, 3 * MIB);
    let p3 = content(13, 2 * MIB);
    let total = p1.len() + p2.len() + p3.len();
    let mut expected = Vec::with_capacity(total);
    expected.extend_from_slice(&p1);
    expected.extend_from_slice(&p2);
    expected.extend_from_slice(&p3);

    let created = world.create_upload(KEY).await.unwrap();
    let upload_id: UploadId = created.upload_id.clone();
    assert!(
        upload_id.as_str().starts_with("chk1:"),
        "upload id {:?} must be the closed chk1 spelling",
        upload_id.as_str()
    );

    // out of order: part 2, then part 3; part 1 is left for after the remount
    let part2 = world
        .upload_part(KEY, &upload_id, 2, p2.clone())
        .await
        .unwrap();
    let part3 = world
        .upload_part(KEY, &upload_id, 3, p3.clone())
        .await
        .unwrap();
    assert_eq!(part2.checksum, Some(sha256_checksum(&p2)));
    assert_eq!(part3.checksum, Some(sha256_checksum(&p3)));

    // list_parts pages: one part per page with a real marker
    let page1 = world.list_parts(KEY, &upload_id, 1, None).await.unwrap();
    assert_eq!(page1.parts.len(), 1);
    assert_eq!(page1.parts[0].part_number.get(), 2);
    assert_eq!(page1.parts[0].size, p2.len() as u64);
    assert_eq!(page1.parts[0].etag.as_ref(), Some(&part2.etag));
    assert!(page1.is_truncated);
    let marker = page1
        .next_part_number_marker
        .expect("a truncated list_parts page names its marker");
    assert_eq!(marker.get(), 2);
    let page2 = world
        .list_parts(KEY, &upload_id, 1, Some(marker))
        .await
        .unwrap();
    assert_eq!(page2.parts.len(), 1);
    assert_eq!(page2.parts[0].part_number.get(), 3);
    assert_eq!(page2.parts[0].etag.as_ref(), Some(&part3.etag));
    assert!(!page2.is_truncated);

    let listed = world.list_uploads("mp/").await.unwrap();
    assert_eq!(listed.uploads.len(), 1);
    assert_eq!(listed.uploads[0].key.as_str(), KEY);
    assert_eq!(listed.uploads[0].upload_id.as_str(), upload_id.as_str());
    assert!(
        listed.uploads[0]
            .initiated
            .as_deref()
            .is_some_and(|at| at.starts_with("20")),
        "initiated must be an RFC3339 timestamp, got {:?}",
        listed.uploads[0].initiated
    );

    // resume through a fresh catalog/store over the same files and spool
    world.remount();
    let listed_after = world.list_uploads("mp/").await.unwrap();
    assert_eq!(
        listed_after.uploads.len(),
        1,
        "the open upload survives a remount"
    );
    let parts_after = world.list_parts(KEY, &upload_id, 100, None).await.unwrap();
    assert_eq!(
        parts_after
            .parts
            .iter()
            .map(|part| part.part_number.get())
            .collect::<Vec<_>>(),
        vec![2, 3]
    );

    // the missing part 1 closes the gap: chunk 0 (4 MiB) is finalized now
    let part1 = world
        .upload_part(KEY, &upload_id, 1, p1.clone())
        .await
        .unwrap();
    assert_eq!(part1.checksum, Some(sha256_checksum(&p1)));
    assert_eq!(
        world.count_chunk_rows(),
        1,
        "parts 1+2+3 fill exactly one 4 MiB chunk and leave a 2.5 MiB tail"
    );
    assert_eq!(world.data_count("m0").await, 1);
    let all_parts = world.list_parts(KEY, &upload_id, 100, None).await.unwrap();
    assert_eq!(
        all_parts
            .parts
            .iter()
            .map(|part| part.part_number.get())
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );

    let parts: Vec<(u32, Etag)> = vec![
        (1, part1.etag.clone()),
        (2, part2.etag.clone()),
        (3, part3.etag.clone()),
    ];
    let done = world
        .complete_upload(KEY, &upload_id, &parts, WriteCondition::CreateNew)
        .await
        .unwrap();
    assert_revision_generation(&done.revision, 1);
    assert_eq!(done.size, Some(total as u64));
    assert_eq!(done.checksum, None);
    assert_eq!(world.get_full(KEY).await.unwrap(), expected);
    assert_eq!(world.head_meta(KEY).await.unwrap().size, total as u64);
    assert_eq!(world.count_chunk_rows(), 2, "4 MiB chunk + 2.5 MiB tail");
    assert_eq!(world.count_piece_rows(), 2);
    assert_eq!(world.indexed_used("m0"), total as u64);
    assert_eq!(
        world.upload_state(upload_id.as_str()).as_deref(),
        Some("completed")
    );
    assert!(
        !world.spool_upload_dir(upload_id.as_str()).exists(),
        "a completed upload removes its spool directory"
    );
    // repeating the complete is idempotent and returns the same revision
    let repeated = world
        .complete_upload(KEY, &upload_id, &parts, WriteCondition::CreateNew)
        .await
        .unwrap();
    assert_eq!(repeated.revision.etag, done.revision.etag);
    assert_eq!(repeated.size, Some(total as u64));

    // CreateNew complete over an existing file is refused and cleans the upload
    const EXISTING: &str = "mp/existing.bin";
    let v1 = world.put_new(EXISTING, b"version one".to_vec()).await;
    let rev1 = rev_etag(&v1.revision);
    let created = world.create_upload(EXISTING).await.unwrap();
    let conflict_upload = created.upload_id.clone();
    let conflict_part = world
        .upload_part(EXISTING, &conflict_upload, 1, b"replacement bytes".to_vec())
        .await
        .unwrap();
    let refused = world
        .complete_upload(
            EXISTING,
            &conflict_upload,
            &[(1, conflict_part.etag.clone())],
            WriteCondition::CreateNew,
        )
        .await
        .expect_err("CreateNew complete over an existing file must fail");
    assert!(
        matches!(refused, StorageError::PreconditionFailed),
        "expected PreconditionFailed, got {refused:?}"
    );
    match world
        .list_parts(EXISTING, &conflict_upload, 100, None)
        .await
    {
        Err(StorageError::NoSuchUpload(_)) => {}
        other => panic!("a refused complete must clean its upload: {other:?}"),
    }
    assert!(
        world
            .list_uploads(EXISTING)
            .await
            .unwrap()
            .uploads
            .is_empty(),
        "the refused upload is not listed"
    );
    assert_eq!(world.get_full(EXISTING).await.unwrap(), b"version one");
    assert_eq!(
        world
            .head_meta(EXISTING)
            .await
            .unwrap()
            .revision
            .etag
            .as_ref(),
        Some(&rev1)
    );
    // the same key is ours to overwrite when the condition names the current revision
    let created = world.create_upload(EXISTING).await.unwrap();
    let overwrite_upload = created.upload_id.clone();
    let new_body = b"second generation through multipart".to_vec();
    let part = world
        .upload_part(EXISTING, &overwrite_upload, 1, new_body.clone())
        .await
        .unwrap();
    let overwritten = world
        .complete_upload(
            EXISTING,
            &overwrite_upload,
            &[(1, part.etag.clone())],
            match_etag(&rev1),
        )
        .await
        .unwrap();
    assert_revision_generation(&overwritten.revision, 2);
    assert_eq!(world.get_full(EXISTING).await.unwrap(), new_body);

    // abort removes the upload and its spool, is idempotent, creates no file
    const ABORTED: &str = "mp/abort.bin";
    let created = world.create_upload(ABORTED).await.unwrap();
    let aborted_id = created.upload_id.clone();
    world
        .upload_part(ABORTED, &aborted_id, 1, b"abort me".to_vec())
        .await
        .unwrap();
    world.abort_upload(ABORTED, &aborted_id).await.unwrap();
    world.abort_upload(ABORTED, &aborted_id).await.unwrap();
    match world.list_parts(ABORTED, &aborted_id, 100, None).await {
        Err(StorageError::NoSuchUpload(_)) => {}
        other => panic!("an aborted upload must not list parts: {other:?}"),
    }
    assert!(
        world
            .list_uploads(ABORTED)
            .await
            .unwrap()
            .uploads
            .is_empty()
    );
    assert!(
        !world.spool_upload_dir(aborted_id.as_str()).exists(),
        "abort must remove the spool directory"
    );
    assert!(
        world.head_meta(ABORTED).await.is_err(),
        "abort must not create a file"
    );

    world.cleanup().await;
}
