//! The spool on disk: closed upload-id paths, atomic part files, generation
//! state files, crash-window reconcile, corrupt state refusals and (on
//! Windows) a junction planted in the spool being refused.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod multipart_support;
mod store_support;

use multipart_support::{abort, complete_etags, create_upload, upload_part, upload_part_raw};
use s3drive_core::{UploadId, WriteCondition};
use s3drive_storage::{ObjectStore, StorageError};
use store_support::{CHUNK_SIZE, StoreFixture, content, small_chunk_policy, storage_key};
use tokio_util::sync::CancellationToken;

fn spool_dir(fixture: &StoreFixture, upload_id: &UploadId) -> std::path::PathBuf {
    let hex: String = upload_id
        .as_str()
        .strip_prefix("chk1:")
        .unwrap()
        .chars()
        .filter(|ch| *ch != '-')
        .collect();
    fixture.store.spool_dir().join(format!("chk1_{hex}"))
}

fn file_names(dir: &std::path::Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .flatten()
                .map(|entry| entry.file_name().to_string_lossy().into_owned())
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    names
}

#[tokio::test]
async fn hostile_upload_ids_never_become_paths() {
    let fixture = StoreFixture::new("mp-spool-ids", &[("a", "d1")]);
    let hostile = [
        "chk1:../../../etc/passwd",
        "chk1:..\\..\\escape",
        "chk1:0190a5b2-0000-4000-8000-000000000000", // version 4, not v7
        "chk1:0190A5B2-0000-7000-8000-000000000000", // uppercase
        "chk1:0190a5b2-0000-7000-8000-00000000000g", // not hex
        "chk1:0190a5b2-0000-7000-8000-0000000000000", // too long
        "chk0:0190a5b2-0000-7000-8000-000000000000", // wrong prefix
        "chk1:",
    ];
    for raw in hostile {
        let upload_id = UploadId::new(raw).unwrap();
        let error = upload_part_raw(&fixture, "f", &upload_id, 1, b"x".to_vec(), false)
            .await
            .unwrap_err();
        assert!(
            matches!(error, StorageError::InvalidRequest(_)),
            "{raw}: {error:?}"
        );
        let error = abort(&fixture, "f", &upload_id).await.unwrap_err();
        assert!(
            matches!(error, StorageError::InvalidRequest(_)),
            "{raw}: {error:?}"
        );
        let error = fixture
            .store
            .list_parts(
                s3drive_storage::ListPartsRequest::new(storage_key("f"), upload_id.clone()),
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(error, StorageError::InvalidRequest(_)),
            "{raw}: {error:?}"
        );
        let error = fixture
            .store
            .complete_multipart(
                s3drive_storage::CompleteMultipartRequest::new(
                    storage_key("f"),
                    upload_id,
                    multipart_support::completed(&[(1, "p-0000000000000000")]),
                ),
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(error, StorageError::InvalidRequest(_)),
            "{raw}: {error:?}"
        );
    }
    assert!(
        !fixture.store.spool_dir().exists(),
        "no hostile id may create a spool directory"
    );
}

#[tokio::test]
async fn the_upload_id_maps_to_a_colon_free_directory_and_expected_files() {
    let fixture = StoreFixture::new("mp-spool-layout", &[("a", "d1")]);
    let key = "s3drive/data/layout";
    let upload_id = create_upload(&fixture, key).await;
    let dir = spool_dir(&fixture, &upload_id);
    assert!(dir.is_dir());
    let dir_name = dir.file_name().unwrap().to_string_lossy().into_owned();
    assert!(dir_name.starts_with("chk1_"), "{dir_name}");
    assert!(
        !dir_name.contains(':'),
        "no colon in a Windows directory name"
    );

    // a small part folds into the tail; state generation 1 is committed
    upload_part(&fixture, key, &upload_id, 1, b"hello".to_vec()).await;
    let names = file_names(&dir);
    assert_eq!(
        names,
        vec![
            "state-00000000000000000001.json".to_owned(),
            "tail-00000000000000000001.bin".to_owned(),
        ]
    );
    assert_eq!(
        std::fs::read(dir.join("tail-00000000000000000001.bin")).unwrap(),
        b"hello"
    );
    let state: serde_json::Value = serde_json::from_slice(
        &std::fs::read(dir.join("state-00000000000000000001.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(state["version"], 1);
    assert_eq!(state["upload_id"], upload_id.as_str());
    assert_eq!(state["chunk_size"], fixture.policy.chunk_size);
    assert_eq!(state["generation"], 1);
    assert_eq!(state["chunks_finalized"], 0);
    assert_eq!(state["absorbed_parts"], 1);
    assert_eq!(state["tail_len"], 5);

    // a far-out-of-order part number becomes a 5-digit file name
    let far = upload_part(&fixture, key, &upload_id, 10000, b"tail-end".to_vec()).await;
    assert!(dir.join("10000.part").is_file());
    assert!(far.etag.as_str().starts_with("p-"));
    let listed = fixture
        .store
        .list_parts(
            s3drive_storage::ListPartsRequest::new(storage_key(key), upload_id.clone()),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(listed.parts.len(), 2);

    abort(&fixture, key, &upload_id).await.unwrap();
    assert!(!dir.exists());
}

#[tokio::test]
async fn a_corrupt_state_file_is_a_typed_refusal_and_abort_still_cleans_up() {
    let fixture = StoreFixture::new("mp-spool-corrupt", &[("a", "d1")]);
    let key = "s3drive/data/corrupt";
    let upload_id = create_upload(&fixture, key).await;
    let dir = spool_dir(&fixture, &upload_id);
    std::fs::write(dir.join("state-00000000000000000001.json"), b"{not json").unwrap();
    let error = upload_part_raw(&fixture, key, &upload_id, 1, b"x".to_vec(), false)
        .await
        .unwrap_err();
    assert!(matches!(error, StorageError::Provider { .. }), "{error:?}");
    // abort does not read the state: it still removes the rows and the spool
    abort(&fixture, key, &upload_id).await.unwrap();
    assert!(!dir.exists());
    assert_eq!(fixture.sql_count("SELECT COUNT(*) FROM chunk_uploads"), 0);
}

#[tokio::test]
async fn a_state_ahead_of_the_catalog_is_refused() {
    let fixture = StoreFixture::new("mp-spool-ahead", &[("a", "d1")]);
    let key = "s3drive/data/ahead";
    let upload_id = create_upload(&fixture, key).await;
    let dir = spool_dir(&fixture, &upload_id);
    let state = serde_json::json!({
        "version": 1,
        "upload_id": upload_id.as_str(),
        "chunk_size": CHUNK_SIZE,
        "generation": 1,
        "chunks_finalized": 5,
        "absorbed_parts": 0,
        "tail_len": 0,
    });
    std::fs::write(
        dir.join("state-00000000000000000001.json"),
        serde_json::to_vec(&state).unwrap(),
    )
    .unwrap();
    std::fs::write(dir.join("tail-00000000000000000001.bin"), b"").unwrap();
    let error = upload_part_raw(&fixture, key, &upload_id, 1, b"x".to_vec(), false)
        .await
        .unwrap_err();
    assert!(matches!(error, StorageError::Provider { .. }), "{error:?}");
    abort(&fixture, key, &upload_id).await.unwrap();
    assert!(!dir.exists());
}

#[tokio::test]
async fn a_crash_between_the_chunk_record_and_the_tail_update_is_reconciled() {
    let fixture = StoreFixture::with_policy("mp-spool-crash", &[("a", "d1")], small_chunk_policy());
    let key = "s3drive/data/crash-tail";
    let total = CHUNK_SIZE as usize + 100;
    let data = content(13, total);
    let upload_id = create_upload(&fixture, key).await;
    let first = upload_part(
        &fixture,
        key,
        &upload_id,
        1,
        data[..CHUNK_SIZE as usize].to_vec(),
    )
    .await;
    assert_eq!(
        fixture.sql_count("SELECT chunks_finalized FROM chunk_uploads"),
        1
    );
    let dir = spool_dir(&fixture, &upload_id);

    // Recreate the exact on-disk state of a crash after the catalog chunk
    // record and before the tail update: catalog says 1 chunk, the spool state
    // still says 0 with the chunk's bytes sitting in the tail.
    let crashed = serde_json::json!({
        "version": 1,
        "upload_id": upload_id.as_str(),
        "chunk_size": CHUNK_SIZE,
        "generation": 3,
        "chunks_finalized": 0,
        "absorbed_parts": 1,
        "tail_len": CHUNK_SIZE,
    });
    std::fs::write(
        dir.join("state-00000000000000000003.json"),
        serde_json::to_vec(&crashed).unwrap(),
    )
    .unwrap();
    std::fs::write(
        dir.join("tail-00000000000000000003.bin"),
        &data[..CHUNK_SIZE as usize],
    )
    .unwrap();

    // the next part reconciles the tail (drops the already-recorded chunk) and
    // keeps the new bytes waiting in the tail
    let second = upload_part(
        &fixture,
        key,
        &upload_id,
        2,
        data[CHUNK_SIZE as usize..].to_vec(),
    )
    .await;
    // the old generation files were cleaned up; the current state carries
    // chunks_finalized 1, absorbed_parts 2 and the 100-byte tail
    let current_state_path = file_names(&dir)
        .into_iter()
        .filter(|name| name.starts_with("state-"))
        .max()
        .unwrap();
    let current: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.join(current_state_path)).unwrap()).unwrap();
    assert_eq!(current["chunks_finalized"], 1);
    assert_eq!(current["absorbed_parts"], 2);
    assert_eq!(current["tail_len"], 100);

    let outcome = complete_etags(
        &fixture,
        key,
        &upload_id,
        &[
            (1, first.etag.as_str().to_owned()),
            (2, second.etag.as_str().to_owned()),
        ],
        WriteCondition::CreateNew,
        Some(multipart_support::composite_checksum(&[
            &data[..CHUNK_SIZE as usize],
            &data[CHUNK_SIZE as usize..],
        ])),
    )
    .await
    .unwrap();
    assert_eq!(outcome.size, Some(total as u64));
    assert_eq!(
        fixture.get_full(key).await.unwrap().data.as_ref(),
        data.as_slice()
    );
}

#[tokio::test]
async fn a_leftover_part_file_of_an_absorbed_part_and_orphan_tails_are_cleaned() {
    let fixture = StoreFixture::new("mp-spool-leftovers", &[("a", "d1")]);
    let key = "s3drive/data/leftovers";
    let upload_id = create_upload(&fixture, key).await;
    let dir = spool_dir(&fixture, &upload_id);
    let one = upload_part(&fixture, key, &upload_id, 1, b"aaaa".to_vec()).await;
    assert!(
        !dir.join("00001.part").exists(),
        "absorbed part file deleted"
    );

    // crash leftovers: the absorbed part file comes back, and an orphan tail
    // of a generation that was never committed exists
    std::fs::write(dir.join("00001.part"), b"duplicate").unwrap();
    std::fs::write(dir.join("tail-00000000000000000009.bin"), b"orphan").unwrap();

    let two = upload_part(&fixture, key, &upload_id, 2, b"bbbb".to_vec()).await;
    assert!(!dir.join("00001.part").exists(), "leftover cleaned");
    assert!(!dir.join("tail-00000000000000000009.bin").exists());
    assert!(!dir.join("state-00000000000000000009.json").exists());

    complete_etags(
        &fixture,
        key,
        &upload_id,
        &[
            (1, one.etag.as_str().to_owned()),
            (2, two.etag.as_str().to_owned()),
        ],
        WriteCondition::CreateNew,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        fixture.get_full(key).await.unwrap().data.as_ref(),
        b"aaaabbbb"
    );
}

#[cfg(windows)]
#[tokio::test]
async fn a_junction_planted_in_the_spool_is_refused_and_nothing_is_written() {
    let fixture = StoreFixture::new("mp-spool-junction", &[("a", "d1")]);
    let key = "s3drive/data/junction";
    let upload_id = create_upload(&fixture, key).await;
    let dir = spool_dir(&fixture, &upload_id);
    let outside = fixture.dir.join("outside");
    std::fs::create_dir_all(&outside).unwrap();
    // replace the empty upload directory with a junction to the outside dir
    std::fs::remove_dir(&dir).unwrap();
    let made = std::process::Command::new("cmd")
        .args(["/C", "mklink", "/J"])
        .arg(&dir)
        .arg(&outside)
        .status()
        .is_ok_and(|status| status.success());
    assert!(
        made,
        "mklink /J failed; the test needs an NTFS temp directory"
    );

    let error = upload_part_raw(&fixture, key, &upload_id, 1, b"escape".to_vec(), false)
        .await
        .unwrap_err();
    assert!(matches!(error, StorageError::Provider { .. }), "{error:?}");
    assert!(
        std::fs::read_dir(&outside).unwrap().next().is_none(),
        "nothing may be written through the junction"
    );
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_upload_parts"),
        0
    );

    // unlink the junction as a link and clean up the upload
    std::fs::remove_dir(&dir).unwrap();
    abort(&fixture, key, &upload_id).await.unwrap();
    std::fs::remove_dir(&outside).unwrap();
}

#[tokio::test]
async fn a_part_named_with_the_wrong_number_is_not_accepted_by_complete() {
    let fixture = StoreFixture::new("mp-spool-number", &[("a", "d1")]);
    let key = "s3drive/data/number";
    let upload_id = create_upload(&fixture, key).await;
    let one = upload_part(&fixture, key, &upload_id, 1, b"one".to_vec()).await;
    // part 3 uploaded beyond a gap: complete naming only 1 cannot pass
    let three = upload_part(&fixture, key, &upload_id, 3, b"three".to_vec()).await;
    let error = complete_etags(
        &fixture,
        key,
        &upload_id,
        &[(1, one.etag.as_str().to_owned())],
        WriteCondition::CreateNew,
        None,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, StorageError::InvalidRequest(_)),
        "{error:?}"
    );
    let _ = three;
}
