//! Complete-time conditions, refusals and cleanup: the condition is evaluated
//! on complete, a refused complete forgets the upload and its spool, and a
//! successful complete answers idempotently on a repeat.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod multipart_support;
mod store_support;

use multipart_support::{
    abort, complete_etags, complete_raw, composite_checksum, create_upload, sha256_checksum,
    upload_part, upload_part_raw,
};
use s3drive_core::{CompletedPart, Etag, PartNumber, Revision, WriteCondition};
use s3drive_storage::{ObjectStore, StorageError};
use store_support::{CHUNK_SIZE, StoreFixture, content, small_chunk_policy, storage_key};
use tokio_util::sync::CancellationToken;

fn spool_dir_of(fixture: &StoreFixture, upload_id: &s3drive_core::UploadId) -> std::path::PathBuf {
    let hex: String = upload_id
        .as_str()
        .strip_prefix("chk1:")
        .unwrap()
        .chars()
        .filter(|ch| *ch != '-')
        .collect();
    fixture.store.spool_dir().join(format!("chk1_{hex}"))
}

fn upload_rows(fixture: &StoreFixture) -> i64 {
    fixture.sql_count("SELECT COUNT(*) FROM chunk_uploads")
}

#[tokio::test]
async fn create_new_on_an_existing_file_refuses_and_cleans_the_upload() {
    let fixture =
        StoreFixture::with_policy("mp-cond-createnew", &[("a", "d1")], small_chunk_policy());
    let key = "s3drive/data/exists";
    let original = content(1, 1_000);
    fixture.put_new(key, original.clone()).await;

    let upload_id = create_upload(&fixture, key).await;
    // a full chunk finalized before complete fails -> the chunk stays
    // unreferenced, the upload rows and spool are gone
    let part = upload_part(
        &fixture,
        key,
        &upload_id,
        1,
        content(2, CHUNK_SIZE as usize),
    )
    .await;
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_upload_chunks"),
        1
    );
    let dir = spool_dir_of(&fixture, &upload_id);
    assert!(dir.is_dir());

    let error = complete_etags(
        &fixture,
        key,
        &upload_id,
        &[(1, part.etag.as_str().to_owned())],
        WriteCondition::CreateNew,
        None,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, StorageError::PreconditionFailed),
        "{error:?}"
    );

    assert_eq!(upload_rows(&fixture), 0);
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_upload_chunks"),
        0
    );
    assert!(!dir.exists(), "refused complete removes the spool");
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_transactions WHERE state = 'aborted'"),
        1
    );
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_transactions WHERE state = 'prepare'"),
        0
    );
    // the existing file is untouched and still generation 1
    assert_eq!(fixture.file_row(key).unwrap().generation, 1);
    assert_eq!(
        fixture.get_full(key).await.unwrap().data.as_ref(),
        original.as_slice()
    );
    // the finalized chunk is unreferenced (GC would collect it)
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_refs WHERE file_key = 's3drive/data/exists'"),
        1
    );
}

#[tokio::test]
async fn match_etag_and_match_revision_guard_the_complete() {
    let fixture = StoreFixture::new("mp-cond-match", &[("a", "d1")]);
    let key = "s3drive/data/match";
    let first = fixture.put_new(key, b"first".to_vec()).await;
    let rev1 = first.revision.etag.clone().unwrap();
    let rev1_quoted = rev1.clone();

    // a stale etag fails and forgets the upload
    let stale_upload = create_upload(&fixture, key).await;
    let part = upload_part(&fixture, key, &stale_upload, 1, b"second".to_vec()).await;
    let error = complete_etags(
        &fixture,
        key,
        &stale_upload,
        &[(1, part.etag.as_str().to_owned())],
        WriteCondition::MatchEtag(Etag::new("\"c9-deadbeefdeadbeef\"").unwrap()),
        None,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, StorageError::PreconditionFailed),
        "{error:?}"
    );
    assert_eq!(upload_rows(&fixture), 0);
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_transactions WHERE state = 'aborted'"),
        1
    );

    // a fresh upload with the matching etag succeeds
    let upload_id = create_upload(&fixture, key).await;
    let part = upload_part(&fixture, key, &upload_id, 1, b"second".to_vec()).await;
    let outcome = complete_etags(
        &fixture,
        key,
        &upload_id,
        &[(1, part.etag.as_str().to_owned())],
        WriteCondition::MatchEtag(rev1_quoted.clone()),
        None,
    )
    .await
    .unwrap();
    let rev2 = outcome.revision.etag.clone().unwrap();
    assert!(rev2.as_str().starts_with("\"c2-"));
    assert_eq!(
        fixture.get_full(key).await.unwrap().data.as_ref(),
        b"second"
    );

    // MatchRevision works the same way
    let upload_id = create_upload(&fixture, key).await;
    let part = upload_part(&fixture, key, &upload_id, 1, b"third".to_vec()).await;
    let outcome = complete_etags(
        &fixture,
        key,
        &upload_id,
        &[(1, part.etag.as_str().to_owned())],
        WriteCondition::MatchRevision(Revision::from_etag(rev2)),
        None,
    )
    .await
    .unwrap();
    assert!(outcome.revision.etag.unwrap().as_str().starts_with("\"c3-"));
    assert_eq!(fixture.get_full(key).await.unwrap().data.as_ref(), b"third");
}

#[tokio::test]
async fn unconditional_complete_is_refused_and_cleans_up() {
    let fixture = StoreFixture::new("mp-cond-uncond", &[("a", "d1")]);
    let key = "s3drive/data/uncond";
    let upload_id = create_upload(&fixture, key).await;
    let part = upload_part(&fixture, key, &upload_id, 1, b"data".to_vec()).await;
    let error = complete_etags(
        &fixture,
        key,
        &upload_id,
        &[(1, part.etag.as_str().to_owned())],
        WriteCondition::Unconditional,
        None,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, StorageError::InvalidRequest(_)),
        "{error:?}"
    );
    assert_eq!(upload_rows(&fixture), 0);
    assert!(fixture.file_row(key).is_none());
}

#[tokio::test]
async fn a_base_generation_moved_under_the_upload_is_a_precondition_failure() {
    let fixture = StoreFixture::new("mp-cond-moved", &[("a", "d1")]);
    let key = "s3drive/data/moved";
    let upload_id = create_upload(&fixture, key).await;
    let part = upload_part(&fixture, key, &upload_id, 1, b"from-multipart".to_vec()).await;

    // An open multipart transaction holds the one active slot for
    // (file, base + 1), so a normal put to the same generation is refused by
    // the catalog. Simulate the slot being cleared out of band (a tampered
    // catalog / multi-host slip) and another writer committing generation 1;
    // complete's base-generation CAS must still refuse.
    fixture
        .shared
        .lock()
        .unwrap()
        .write_immediate(|tx| -> Result<(), s3drive_catalog::pool::CatalogError> {
            tx.execute(
                "UPDATE chunk_transactions SET state = 'aborted' WHERE upload_id = ?1",
                rusqlite::params![upload_id.as_str()],
            )?;
            Ok(())
        })
        .unwrap();
    let other = fixture.put_new(key, b"from-put".to_vec()).await;

    // the condition matches the *current* revision, but the upload's base
    // generation is stale: the base CAS refuses it
    let error = complete_etags(
        &fixture,
        key,
        &upload_id,
        &[(1, part.etag.as_str().to_owned())],
        WriteCondition::MatchEtag(other.revision.etag.clone().unwrap()),
        None,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, StorageError::PreconditionFailed),
        "{error:?}"
    );
    assert_eq!(upload_rows(&fixture), 0);
    assert_eq!(
        fixture.get_full(key).await.unwrap().data.as_ref(),
        b"from-put"
    );
    assert_eq!(fixture.file_row(key).unwrap().generation, 1);
}

#[tokio::test]
async fn an_open_upload_holds_the_active_transaction_slot_for_its_generation() {
    let fixture = StoreFixture::new("mp-cond-slot", &[("a", "d1")]);
    let key = "s3drive/data/slot";
    let upload_id = create_upload(&fixture, key).await;
    // a put to the same next generation is refused while the upload is open:
    // the upload holds the active transaction slot, a same-base conflict
    let error = fixture
        .put_raw(key, b"x".to_vec(), WriteCondition::CreateNew)
        .await
        .unwrap_err();
    assert!(
        matches!(error, StorageError::PreconditionFailed),
        "{error:?}"
    );
    abort(&fixture, key, &upload_id).await.unwrap();
    // after abort the slot is free and a put succeeds
    fixture.put_new(key, b"x".to_vec()).await;
}

#[tokio::test]
async fn composite_checksum_mismatch_is_refused_and_forgets_the_upload() {
    let fixture = StoreFixture::new("mp-cond-composite", &[("a", "d1")]);
    let key = "s3drive/data/composite";
    let upload_id = create_upload(&fixture, key).await;
    let part = upload_part(&fixture, key, &upload_id, 1, b"hello".to_vec()).await;
    // wrong composite: checksum of other bytes
    let wrong = composite_checksum(&[b"world"]);
    let error = complete_etags(
        &fixture,
        key,
        &upload_id,
        &[(1, part.etag.as_str().to_owned())],
        WriteCondition::CreateNew,
        Some(wrong),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, StorageError::ChecksumMismatch { .. }),
        "{error:?}"
    );
    assert_eq!(upload_rows(&fixture), 0);
    assert!(fixture.file_row(key).is_none());

    // the right composite succeeds
    let upload_id = create_upload(&fixture, key).await;
    let part = upload_part(&fixture, key, &upload_id, 1, b"hello".to_vec()).await;
    assert_eq!(part.checksum, Some(sha256_checksum(b"hello")));
    let outcome = complete_etags(
        &fixture,
        key,
        &upload_id,
        &[(1, part.etag.as_str().to_owned())],
        WriteCondition::CreateNew,
        Some(composite_checksum(&[b"hello"])),
    )
    .await
    .unwrap();
    assert_eq!(outcome.size, Some(5));
}

#[tokio::test]
async fn complete_validates_part_list_etags_and_upload_identity() {
    let fixture = StoreFixture::new("mp-cond-parts", &[("a", "d1")]);
    let key = "s3drive/data/parts";
    let upload_id = create_upload(&fixture, key).await;
    let one = upload_part(&fixture, key, &upload_id, 1, b"one".to_vec()).await;
    let three = upload_part(&fixture, key, &upload_id, 3, b"three".to_vec()).await;

    // a gap in the number list is refused
    let error = complete_etags(
        &fixture,
        key,
        &upload_id,
        &[
            (1, one.etag.as_str().to_owned()),
            (3, three.etag.as_str().to_owned()),
        ],
        WriteCondition::CreateNew,
        None,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&error, StorageError::InvalidRequest(message) if message.contains("part 2")),
        "{error:?}"
    );
    assert_eq!(
        upload_rows(&fixture),
        0,
        "a refused complete forgets the upload"
    );

    // unknown upload id (well-formed) is NoSuchUpload
    let ghost = multipart_support::upload_id_from("chk1:0190a5b2-0000-7000-8000-000000000000");
    let error = complete_raw(
        &fixture,
        key,
        &ghost,
        multipart_support::completed(&[(1, "p-0000000000000000")]),
        WriteCondition::CreateNew,
        None,
    )
    .await
    .unwrap_err();
    assert!(matches!(error, StorageError::NoSuchUpload(_)), "{error:?}");

    // a fresh upload: a mismatched etag is refused
    let upload_id = create_upload(&fixture, key).await;
    let part = upload_part(&fixture, key, &upload_id, 1, b"body".to_vec()).await;
    let completed = vec![CompletedPart::new(
        PartNumber::new(1).unwrap(),
        Etag::new("p-deadbeefdeadbeef").unwrap(),
    )];
    let error = complete_raw(
        &fixture,
        key,
        &upload_id,
        completed,
        WriteCondition::CreateNew,
        None,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, StorageError::InvalidRequest(_)),
        "{error:?}"
    );

    // the wrong key cannot complete somebody else's upload
    let upload_id = create_upload(&fixture, key).await;
    let part2 = upload_part(&fixture, key, &upload_id, 1, b"body".to_vec()).await;
    let error = complete_etags(
        &fixture,
        "s3drive/data/other",
        &upload_id,
        &[(1, part2.etag.as_str().to_owned())],
        WriteCondition::CreateNew,
        None,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, StorageError::InvalidRequest(_)),
        "{error:?}"
    );
    // and it is still open for its real key
    assert_eq!(upload_rows(&fixture), 1);
    let _ = part;
}

#[tokio::test]
async fn a_repeated_complete_after_success_answers_the_same_revision() {
    let fixture = StoreFixture::new("mp-cond-repeat", &[("a", "d1")]);
    let key = "s3drive/data/repeat";
    let upload_id = create_upload(&fixture, key).await;
    let part = upload_part(&fixture, key, &upload_id, 1, b"once".to_vec()).await;
    let first = complete_etags(
        &fixture,
        key,
        &upload_id,
        &[(1, part.etag.as_str().to_owned())],
        WriteCondition::CreateNew,
        Some(composite_checksum(&[b"once"])),
    )
    .await
    .unwrap();
    let revision = first.revision.clone();

    // lost answer: fs repeats the complete with the same parts; the upload is
    // completed, so the committed revision comes back without touching anything
    let second = complete_etags(
        &fixture,
        key,
        &upload_id,
        &[(1, part.etag.as_str().to_owned())],
        WriteCondition::CreateNew,
        Some(composite_checksum(&[b"once"])),
    )
    .await
    .unwrap();
    assert_eq!(second.revision, revision);
    assert_eq!(second.size, Some(4));
    assert_eq!(fixture.file_row(key).unwrap().generation, 1);
    assert_eq!(fixture.journal_records().await.len(), 1);

    // a completed upload is no longer open: upload_part/list_parts are gone
    let error = upload_part_raw(&fixture, key, &upload_id, 2, b"more".to_vec(), false)
        .await
        .unwrap_err();
    assert!(matches!(error, StorageError::NoSuchUpload(_)), "{error:?}");
}

#[tokio::test]
async fn complete_recovers_the_lost_answer_when_publish_committed_but_the_row_stayed_open() {
    let fixture = StoreFixture::new("mp-cond-lost-answer", &[("a", "d1")]);
    let key = "s3drive/data/lost-answer";
    let upload_id = create_upload(&fixture, key).await;
    let part = upload_part(&fixture, key, &upload_id, 1, b"once".to_vec()).await;
    let first = complete_etags(
        &fixture,
        key,
        &upload_id,
        &[(1, part.etag.as_str().to_owned())],
        WriteCondition::CreateNew,
        Some(composite_checksum(&[b"once"])),
    )
    .await
    .unwrap();
    // simulate the crash window: the transaction is complete, the file is
    // committed, but the upload row never moved off 'open'
    fixture
        .shared
        .lock()
        .unwrap()
        .write_immediate(|tx| -> Result<(), s3drive_catalog::pool::CatalogError> {
            tx.execute(
                "UPDATE chunk_uploads SET state = 'open' WHERE upload_id = ?1",
                rusqlite::params![upload_id.as_str()],
            )?;
            Ok(())
        })
        .unwrap();
    let repeat = complete_etags(
        &fixture,
        key,
        &upload_id,
        &[(1, part.etag.as_str().to_owned())],
        WriteCondition::CreateNew,
        Some(composite_checksum(&[b"once"])),
    )
    .await
    .unwrap();
    assert_eq!(repeat.revision, first.revision);
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_uploads WHERE state = 'completed'"),
        1
    );
    assert_eq!(fixture.file_row(key).unwrap().generation, 1);
}

#[tokio::test]
async fn completing_an_aborted_upload_is_no_such_upload() {
    let fixture = StoreFixture::new("mp-cond-aborted", &[("a", "d1")]);
    let key = "s3drive/data/aborted-complete";
    let upload_id = create_upload(&fixture, key).await;
    multipart_support::abort(&fixture, key, &upload_id)
        .await
        .unwrap();
    let error = complete_raw(
        &fixture,
        key,
        &upload_id,
        multipart_support::completed(&[(1, "p-0000000000000000")]),
        WriteCondition::CreateNew,
        None,
    )
    .await
    .unwrap_err();
    assert!(matches!(error, StorageError::NoSuchUpload(_)), "{error:?}");
}

#[tokio::test]
async fn pre_cancelled_multipart_calls_return_cancelled() {
    let fixture = StoreFixture::new("mp-cond-cancel", &[("a", "d1")]);
    let key = "s3drive/data/cancel";
    let upload_id = create_upload(&fixture, key).await;
    let token = CancellationToken::new();
    token.cancel();
    let error = fixture
        .store
        .upload_part(
            s3drive_storage::UploadPartRequest::new(
                storage_key(key),
                upload_id.clone(),
                PartNumber::new(1).unwrap(),
                bytes::Bytes::from_static(b"x"),
            ),
            token.clone(),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, StorageError::Cancelled), "{error:?}");
    let error = fixture
        .store
        .complete_multipart(
            s3drive_storage::CompleteMultipartRequest::new(
                storage_key(key),
                upload_id.clone(),
                multipart_support::completed(&[(1, "p-0000000000000000")]),
            ),
            token.clone(),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, StorageError::Cancelled), "{error:?}");
    let error = fixture
        .store
        .abort_multipart(
            s3drive_storage::AbortMultipartRequest {
                key: storage_key(key),
                upload_id,
            },
            token,
        )
        .await
        .unwrap_err();
    assert!(matches!(error, StorageError::Cancelled), "{error:?}");
    // nothing was written or cleaned up
    assert_eq!(upload_rows(&fixture), 1);
}
