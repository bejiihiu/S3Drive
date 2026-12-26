//! Listing, copy and delete through the real `ChunkStore`.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod store_support;

use s3drive_core::{ReadCondition, WriteCondition};
use s3drive_storage::{ListRequest, StorageError};
use s3drive_transaction::{FILE_DELETE_PAYLOAD_FORMAT, FileDeletePayload, JournalKind};
use store_support::{StoreFixture, content, etag};

#[tokio::test]
async fn list_pages_keys_by_keyset_without_delimiter() {
    let fixture = StoreFixture::new("store-list", &[("a", "d1")]);
    for key in ["a/1", "a/2", "a/b/3", "a/c", "b/x"] {
        fixture.put_new(key, content(key.len() as u8, 10)).await;
    }
    let mut request = ListRequest::new("");
    request.max_keys = 2;
    let first = fixture.list(request.clone()).await.unwrap();
    assert_eq!(
        first
            .entries
            .iter()
            .map(|e| e.key.as_str().to_owned())
            .collect::<Vec<_>>(),
        vec!["a/1", "a/2"]
    );
    assert!(first.is_truncated);
    assert_eq!(first.next_continuation_token.as_deref(), Some("chk1:a/2"));
    for entry in &first.entries {
        assert_eq!(entry.size, 10);
        assert!(entry.revision.etag.is_some());
        assert!(entry.last_modified.is_some());
        assert!(entry.checksum.is_none());
    }

    request.continuation_token = first.next_continuation_token.clone();
    let second = fixture.list(request.clone()).await.unwrap();
    assert_eq!(
        second
            .entries
            .iter()
            .map(|e| e.key.as_str().to_owned())
            .collect::<Vec<_>>(),
        vec!["a/b/3", "a/c"]
    );
    assert!(second.is_truncated);
    assert_eq!(second.next_continuation_token.as_deref(), Some("chk1:a/c"));

    request.continuation_token = second.next_continuation_token.clone();
    let third = fixture.list(request.clone()).await.unwrap();
    assert_eq!(
        third
            .entries
            .iter()
            .map(|e| e.key.as_str().to_owned())
            .collect::<Vec<_>>(),
        vec!["b/x"]
    );
    assert!(!third.is_truncated);
    assert!(third.next_continuation_token.is_none());
}

#[tokio::test]
async fn list_collapses_prefixes_with_a_delimiter_and_hides_deleted() {
    let fixture = StoreFixture::new("store-list-delim", &[("a", "d1")]);
    for key in ["a/1", "a/2", "a/b/3", "a/b/4", "a/c", "b/x"] {
        fixture.put_new(key, content(1, 5)).await;
    }
    let mut request = ListRequest::new("a/");
    request.delimiter = Some("/".to_owned());
    request.max_keys = 2;
    let first = fixture.list(request.clone()).await.unwrap();
    assert_eq!(
        first
            .entries
            .iter()
            .map(|e| e.key.as_str().to_owned())
            .collect::<Vec<_>>(),
        vec!["a/1", "a/2"]
    );
    assert!(first.common_prefixes.is_empty());
    assert!(first.is_truncated);
    let token = first.next_continuation_token.clone().unwrap();

    request.continuation_token = Some(token);
    let second = fixture.list(request.clone()).await.unwrap();
    assert_eq!(
        second
            .entries
            .iter()
            .map(|e| e.key.as_str().to_owned())
            .collect::<Vec<_>>(),
        vec!["a/c"]
    );
    assert_eq!(second.common_prefixes, vec!["a/b/".to_owned()]);
    assert!(!second.is_truncated);
    assert!(second.next_continuation_token.is_none());

    // A deleted file disappears from the listing.
    let row = fixture.file_row("a/1").unwrap();
    let rev = fixture.head("a/1").await.unwrap().revision.etag.unwrap();
    assert_eq!(row.generation, 1);
    fixture
        .delete_with("a/1", ReadCondition::new(Some(rev), None))
        .await
        .unwrap();
    let all = fixture.list(ListRequest::new("a/")).await.unwrap();
    assert!(!all.entries.iter().any(|e| e.key.as_str() == "a/1"));
    assert_eq!(all.entries.len(), 4);
}

#[tokio::test]
async fn list_refuses_foreign_tokens_and_bad_requests() {
    let fixture = StoreFixture::new("store-list-bad", &[("a", "d1")]);
    fixture.put_new("k", content(1, 5)).await;

    let mut request = ListRequest::new("");
    request.continuation_token = Some("chk0:k".to_owned());
    assert!(matches!(
        fixture.list(request).await.unwrap_err(),
        StorageError::InvalidRequest(_)
    ));

    let mut request = ListRequest::new("");
    request.continuation_token = Some("chk1:".to_owned());
    assert!(matches!(
        fixture.list(request).await.unwrap_err(),
        StorageError::InvalidRequest(_)
    ));

    let mut request = ListRequest::new("");
    request.max_keys = 0;
    assert!(matches!(
        fixture.list(request).await.unwrap_err(),
        StorageError::InvalidRequest(_)
    ));

    let mut request = ListRequest::new("");
    request.max_keys = 1_001;
    assert!(matches!(
        fixture.list(request).await.unwrap_err(),
        StorageError::InvalidRequest(_)
    ));

    // A well-formed token from this store that points past every key is an
    // empty last page, not an error.
    let mut request = ListRequest::new("");
    request.continuation_token = Some("chk1:zzzz".to_owned());
    let page = fixture.list(request).await.unwrap();
    assert!(page.entries.is_empty());
    assert!(!page.is_truncated);
}

#[tokio::test]
async fn copy_clones_manifest_refs_without_writing_bytes() {
    let fixture = StoreFixture::new("store-copy", &[("a", "d1")]);
    let data = content(61, 5_000);
    let src = fixture.put_new("src", data.clone()).await;
    let src_rev = src.revision.etag.clone().unwrap();
    let src_refs = fixture.refs("src", 1);
    assert_eq!(fixture.piece_object_count("a"), 1);

    let copied = fixture
        .copy_raw(
            "src",
            "dst",
            ReadCondition::unconditional(),
            WriteCondition::CreateNew,
        )
        .await
        .unwrap();
    assert_eq!(copied.key.as_str(), "dst");
    let dst_rev = copied.revision.etag.clone().unwrap();
    assert!(dst_rev.as_str().starts_with("\"c1-"));
    let dst_row = fixture.file_row("dst").unwrap();
    assert_eq!(dst_row.size, data.len() as u64);
    assert_eq!(dst_row.generation, 1);
    assert_eq!(
        fixture.refs("dst", 1)[0].chunk_id,
        src_refs[0].chunk_id,
        "the copy references the source's chunk id"
    );
    assert_eq!(fixture.sql_count("SELECT COUNT(*) FROM chunks"), 1);
    assert_eq!(fixture.sql_count("SELECT COUNT(*) FROM chunk_pieces"), 1);
    assert_eq!(
        fixture.piece_object_count("a"),
        1,
        "copy wrote no new piece object"
    );
    assert_eq!(
        fixture.get_full("dst").await.unwrap().data.as_ref(),
        data.as_slice()
    );
    // Source untouched.
    assert_eq!(fixture.file_row("src").unwrap().generation, 1);
    assert_eq!(
        fixture.head("src").await.unwrap().revision.etag,
        Some(src_rev.clone())
    );

    // Copy over a live destination needs its revision and clones again.
    let overwritten = fixture
        .copy_raw(
            "src",
            "dst",
            ReadCondition::new(Some(src_rev.clone()), None),
            WriteCondition::MatchEtag(dst_rev.clone()),
        )
        .await
        .unwrap();
    assert_ne!(overwritten.revision.etag, Some(dst_rev.clone()));
    assert_eq!(fixture.file_row("dst").unwrap().generation, 2);
    assert_eq!(fixture.piece_object_count("a"), 1);
    assert_eq!(
        fixture.get_full("dst").await.unwrap().data.as_ref(),
        data.as_slice()
    );
}

#[tokio::test]
async fn copy_conditions_are_checked_on_both_sides() {
    let fixture = StoreFixture::new("store-copy-cond", &[("a", "d1")]);
    fixture.put_new("src", content(62, 100)).await;
    fixture.put_new("dst", content(63, 100)).await;
    let src_rev = fixture.head("src").await.unwrap().revision.etag.unwrap();
    let dst_rev = fixture.head("dst").await.unwrap().revision.etag.unwrap();

    // Source if-match mismatch.
    assert!(matches!(
        fixture
            .copy_raw(
                "src",
                "fresh",
                ReadCondition::new(Some(etag("\"c9-0000000000000000\"")), None),
                WriteCondition::CreateNew,
            )
            .await
            .unwrap_err(),
        StorageError::PreconditionFailed
    ));
    // Source if-none-match matching the current revision.
    assert!(matches!(
        fixture
            .copy_raw(
                "src",
                "fresh",
                ReadCondition::new(None, Some(src_rev.clone())),
                WriteCondition::CreateNew,
            )
            .await
            .unwrap_err(),
        StorageError::PreconditionFailed
    ));
    // Destination CreateNew on a live key.
    assert!(matches!(
        fixture
            .copy_raw(
                "src",
                "dst",
                ReadCondition::new(Some(src_rev.clone()), None),
                WriteCondition::CreateNew,
            )
            .await
            .unwrap_err(),
        StorageError::PreconditionFailed
    ));
    // Destination MatchEtag with the wrong etag.
    assert!(matches!(
        fixture
            .copy_raw(
                "src",
                "dst",
                ReadCondition::unconditional(),
                WriteCondition::MatchEtag(etag("\"c9-0000000000000000\"")),
            )
            .await
            .unwrap_err(),
        StorageError::PreconditionFailed
    ));
    // Destination unconditional is refused.
    assert!(matches!(
        fixture
            .copy_raw(
                "src",
                "dst",
                ReadCondition::unconditional(),
                WriteCondition::Unconditional,
            )
            .await
            .unwrap_err(),
        StorageError::InvalidRequest(_)
    ));
    // The matching conditions succeed.
    let ok = fixture
        .copy_raw(
            "src",
            "dst",
            ReadCondition::new(Some(src_rev), None),
            WriteCondition::MatchEtag(dst_rev),
        )
        .await
        .unwrap();
    assert_eq!(ok.key.as_str(), "dst");

    // Empty source copies cleanly.
    fixture.put_new("empty", Vec::new()).await;
    fixture
        .copy_raw(
            "empty",
            "empty-copy",
            ReadCondition::unconditional(),
            WriteCondition::CreateNew,
        )
        .await
        .unwrap();
    let copied = fixture.get_full("empty-copy").await.unwrap();
    assert!(copied.data.is_empty());
    assert_eq!(copied.total_size, Some(0));
}

#[tokio::test]
async fn delete_tombstones_head_and_journal_then_resurrects() {
    let fixture = StoreFixture::new("store-delete", &[("a", "d1")]);
    let data = content(71, 2_000);
    let put = fixture.put_new("gone", data.clone()).await;
    let rev1 = put.revision.etag.clone().unwrap();
    let old_row = fixture.file_row("gone").unwrap();
    let old_sha = old_row.manifest_sha256.clone().unwrap();

    // Condition mismatches leave the file live.
    assert!(matches!(
        fixture
            .delete_with(
                "gone",
                ReadCondition::new(Some(etag("\"c9-0000000000000000\"")), None)
            )
            .await
            .unwrap_err(),
        StorageError::PreconditionFailed
    ));
    assert!(matches!(
        fixture
            .delete_with("gone", ReadCondition::new(None, Some(rev1.clone())))
            .await
            .unwrap_err(),
        StorageError::InvalidRequest(_)
    ));
    assert!(!fixture.file_row("gone").unwrap().is_deleted());

    fixture
        .delete_with("gone", ReadCondition::new(Some(rev1.clone()), None))
        .await
        .unwrap();

    let row = fixture.file_row("gone").unwrap();
    assert!(row.is_deleted());
    assert_eq!(row.generation, 2);
    assert_eq!(row.manifest_sha256.as_deref(), Some(old_sha.as_str()));
    assert!(row.deleted_at_ms.is_some());
    assert_eq!(row.size, data.len() as u64);

    // Reads answer NotFound; the listing hides it; bytes stay for GC.
    assert!(matches!(
        fixture.get_full("gone").await.unwrap_err(),
        StorageError::NotFound { .. }
    ));
    assert!(matches!(
        fixture.head("gone").await.unwrap_err(),
        StorageError::NotFound { .. }
    ));
    assert!(
        fixture
            .list(ListRequest::new(""))
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert_eq!(fixture.piece_object_count("a"), 1);

    // Control head is the deleted generation 2, conditional on the old head.
    let (head, _) = fixture.control_head("gone").await.unwrap();
    assert!(head.deleted);
    assert_eq!(head.generation, 2);
    assert_eq!(head.manifest_sha256, old_sha);
    assert_eq!(head.size, data.len() as u64);
    assert_eq!(
        head.manifest_key,
        fixture
            .plane
            .manifest_key(&s3drive_manifest::FileRef::of_key("gone"), 1)
    );

    // Journal holds the file-commit at seq 1 and the file-delete at seq 2.
    let records = fixture.journal_records().await;
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].seq, 1);
    assert_eq!(records[0].kind, JournalKind::FileCommit);
    assert_eq!(records[1].seq, 2);
    assert_eq!(records[1].kind, JournalKind::FileDelete);
    let payload = FileDeletePayload::from_json(&records[1].payload).unwrap();
    assert_eq!(payload.file_key, "gone");
    assert_eq!(payload.generation, 2);
    assert_eq!(payload.base_generation, 1);
    assert_eq!(payload.manifest_sha256.as_deref(), Some(old_sha.as_str()));
    assert_eq!(payload.size, data.len() as u64);
    assert_eq!(payload.format, FILE_DELETE_PAYLOAD_FORMAT);
    assert!(payload.deleted_at_ms > 0);
    let txn = fixture.sql_count("SELECT COUNT(*) FROM chunk_transactions WHERE state = 'complete'");
    assert_eq!(txn, 2, "put + delete transactions are complete");

    // Repeating the delete answers NotFound (fs treats it as success).
    assert!(matches!(
        fixture
            .delete_with("gone", ReadCondition::unconditional())
            .await
            .unwrap_err(),
        StorageError::NotFound { .. }
    ));

    // A tombstoned file can be created again; the new generation follows the
    // tombstone generation.
    let fresh = content(72, 700);
    let revived = fixture.put_new("gone", fresh.clone()).await;
    assert_eq!(fixture.file_row("gone").unwrap().generation, 3);
    assert!(!fixture.file_row("gone").unwrap().is_deleted());
    assert!(revived.revision.etag.unwrap().as_str().starts_with("\"c3-"));
    assert_eq!(
        fixture.get_full("gone").await.unwrap().data.as_ref(),
        fresh.as_slice()
    );
    let (head, _) = fixture.control_head("gone").await.unwrap();
    assert!(!head.deleted);
    assert_eq!(head.generation, 3);
}
