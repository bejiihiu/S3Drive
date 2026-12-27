//! C3/C4: closed ids and keys, tampered piece provenance, CreateNew
//! immutability and base-generation conflicts.

use std::sync::Arc;

use s3drive_catalog::pool::uploads::{NewUpload, UploadError, create_upload};
use s3drive_catalog::pool::{
    ChunkId as CatalogChunkId, ChunksError, FileRef as CatalogFileRef, FilesError,
    GenerationCommit, PieceSwap, Protection as CatalogProtection, commit_generation,
    piece_swap_member,
};
use s3drive_chunk::{ChunkError, ChunkWrite, ChunkWriteState, PieceWriter};
use s3drive_core::{ByteRange, ObjectKey, ReadCondition, WriteCondition};
use s3drive_manifest::{ChunkId, Protection};
use s3drive_storage::{ListRequest, ObjectStore, PutRequest, StorageError};
use tokio_util::sync::CancellationToken;

use super::support::*;

fn fixed_id(tag: u8) -> ChunkId {
    ChunkId::parse(&format!("{tag:02x}{}", "00".repeat(31))).unwrap()
}

fn raw_chunk_key(id: &ChunkId) -> String {
    let hex = id.to_hex();
    format!("s3drive/chunks/r/{}/{hex}", &hex[..2])
}

fn member_calls(fx: &Fixture) -> u64 {
    fx.hostile
        .values()
        .map(|store| {
            store.get_range_calls()
                + store.put_calls()
                + store.head_calls()
                + store.delete_calls()
                + store.list_calls()
        })
        .sum()
}

#[tokio::test]
async fn reserved_and_hostile_keys_are_refused_before_any_member_call() {
    let fx = Fixture::new("chunk-hostile-keys-reserved", &[("only", "d1")]);
    let chunk_hex = "ab".repeat(32);
    let reserved = [
        ".s3drive/evil".to_owned(),
        ".s3drive/chunks/manifests/x".to_owned(),
        format!("s3drive/chunks/r/ab/{chunk_hex}"),
        "s3drive/chunks/anything".to_owned(),
    ];
    for key in &reserved {
        let calls = member_calls(&fx);
        let err = fx
            .put(key, b"payload".as_slice(), WriteCondition::CreateNew)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                StorageError::Provider { .. } | StorageError::InvalidRequest(_)
            ),
            "{key}: {err:?}"
        );
        assert_eq!(member_calls(&fx), calls, "put {key} reached a member");

        let err = fx.get_full(key).await.unwrap_err();
        assert!(
            matches!(err, StorageError::Provider { .. }),
            "{key}: {err:?}"
        );
        assert_eq!(member_calls(&fx), calls, "get {key} reached a member");

        let err = fx.head(key).await.unwrap_err();
        assert!(
            matches!(err, StorageError::Provider { .. }),
            "{key}: {err:?}"
        );
        assert_eq!(member_calls(&fx), calls, "head {key} reached a member");

        let err = fx
            .delete_with(key, ReadCondition::unconditional())
            .await
            .unwrap_err();
        assert!(
            matches!(err, StorageError::Provider { .. }),
            "{key}: {err:?}"
        );
        assert_eq!(member_calls(&fx), calls, "delete {key} reached a member");

        let err = fx.create_multipart(key).await.unwrap_err();
        assert!(
            matches!(err, StorageError::InvalidRequest(_)),
            "{key}: {err:?}"
        );
        assert_eq!(
            member_calls(&fx),
            calls,
            "create_multipart {key} reached a member"
        );
    }

    // ObjectKey itself refuses the shapes that would escape a prefix or a path
    for hostile in [
        "",
        "/absolute",
        "a/../b",
        "..",
        "a\\b",
        "a/\u{0000}b",
        "a//b",
        "a/./b",
    ] {
        assert!(
            ObjectKey::new(hostile).is_err(),
            "ObjectKey accepted {hostile:?}"
        );
    }
    assert!(ObjectKey::new("a".repeat(1025)).is_ok());
    assert!(ObjectKey::new("s3drive/data/😀/файл").is_ok());
}

#[tokio::test]
async fn list_tokens_limits_and_hostile_prefixes_are_typed_refusals() {
    let fx = Fixture::new("chunk-hostile-keys-list", &[("only", "d1")]);
    fx.put_new("data/a.bin", content(1, 10)).await;
    fx.put_new("data/b.bin", content(2, 10)).await;

    for (max_keys, error_kind) in [(0_u32, true), (1001, true)] {
        let mut request = ListRequest::new("data/".to_owned());
        request.max_keys = max_keys;
        let err = fx.list(request).await.unwrap_err();
        assert!(
            matches!(err, StorageError::InvalidRequest(_)),
            "{max_keys}: {err:?}"
        );
        let _ = error_kind;
    }

    for bad_prefix in ["/data/", "data/\u{0000}", "data/\u{0001}"] {
        let request = ListRequest::new(bad_prefix.to_owned());
        let err = fx.list(request).await.unwrap_err();
        assert!(
            matches!(err, StorageError::InvalidRequest(_)),
            "{bad_prefix:?}: {err:?}"
        );
    }

    for token in [
        "fed1:data/a.bin".to_owned(),
        "chk1:".to_owned(),
        "chk1:data/\u{0001}".to_owned(),
        format!("chk1:{}", "k".repeat(1025)),
        "not-a-token".to_owned(),
    ] {
        let mut request = ListRequest::new("data/".to_owned());
        request.continuation_token = Some(token.clone());
        let err = fx.list(request).await.unwrap_err();
        assert!(
            matches!(err, StorageError::InvalidRequest(_)),
            "{token:?}: {err:?}"
        );
    }

    // a well-formed token naming an absent key is an empty next page, not a reset
    let mut request = ListRequest::new("data/".to_owned());
    request.continuation_token = Some("chk1:zzzz".to_owned());
    let page = fx.list(request).await.unwrap();
    assert!(page.entries.is_empty());
    assert!(!page.is_truncated);

    // repeated token pages are stable and terminate with the keyset cursor
    let mut first = ListRequest::new("data/".to_owned());
    first.max_keys = 1;
    let page1 = fx.list(first.clone()).await.unwrap();
    assert!(page1.is_truncated);
    let token = page1.next_continuation_token.expect("next token");
    let mut second = first.clone();
    second.continuation_token = Some(token.clone());
    let a = fx.list(second.clone()).await.unwrap();
    let b = fx.list(second).await.unwrap();
    assert_eq!(a.entries, b.entries);
    assert_eq!(a.next_continuation_token, b.next_continuation_token);

    // reserved listings do not leak rows and write nothing
    let listed = fx
        .list(ListRequest::new("s3drive/chunks/".to_owned()))
        .await
        .unwrap();
    assert!(listed.entries.is_empty());
    let listed = fx
        .list(ListRequest::new(".s3drive/".to_owned()))
        .await
        .unwrap();
    assert!(listed.entries.is_empty());
}

#[tokio::test]
async fn tampered_piece_rows_are_refused_before_read_swap_and_delete() {
    let fx = Fixture::new("chunk-hostile-keys-pieces", &[("only", "d1")]);
    let data = content(31, 500);
    fx.put_new("data/t.bin", data.clone()).await;
    let chunk_id = fx.refs("data/t.bin")[0].chunk_id.to_string();
    let row = fx.piece_rows(&chunk_id).remove(0);
    let original_endpoint = fx
        .sql_string("SELECT endpoint FROM members WHERE id = 'only'")
        .unwrap();
    let manifest_id = ChunkId::parse(&chunk_id).unwrap();

    let other_hex = "ff".repeat(32);
    let cases: Vec<(&str, String, String)> = vec![
        (
            "key outside the chunk prefix",
            format!(
                "UPDATE chunk_pieces SET physical_key = '.s3drive/chunks/evil' WHERE chunk_id = '{chunk_id}'"
            ),
            format!(
                "UPDATE chunk_pieces SET physical_key = '{}' WHERE chunk_id = '{chunk_id}'",
                row.physical_key
            ),
        ),
        (
            "key of another chunk",
            format!(
                "UPDATE chunk_pieces SET physical_key = 's3drive/chunks/r/ff/{other_hex}' WHERE chunk_id = '{chunk_id}'"
            ),
            format!(
                "UPDATE chunk_pieces SET physical_key = '{}' WHERE chunk_id = '{chunk_id}'",
                row.physical_key
            ),
        ),
        (
            "key_digest mismatch",
            format!(
                "UPDATE chunk_pieces SET key_digest = 'blake3:{}' WHERE chunk_id = '{chunk_id}'",
                "a".repeat(64)
            ),
            format!(
                "UPDATE chunk_pieces SET key_digest = '{}' WHERE chunk_id = '{chunk_id}'",
                row.key_digest
            ),
        ),
        (
            "endpoint_fingerprint mismatch",
            format!(
                "UPDATE chunk_pieces SET endpoint_fingerprint = 'sha256:{}' WHERE chunk_id = '{chunk_id}'",
                "b".repeat(64)
            ),
            format!(
                "UPDATE chunk_pieces SET endpoint_fingerprint = '{}' WHERE chunk_id = '{chunk_id}'",
                row.endpoint_fingerprint
            ),
        ),
        (
            "member endpoint moved under the row",
            "UPDATE members SET endpoint = 'https://moved.example.com' WHERE id = 'only'"
                .to_owned(),
            format!("UPDATE members SET endpoint = '{original_endpoint}' WHERE id = 'only'"),
        ),
    ];

    for (label, tamper, restore) in &cases {
        fx.sql_exec(tamper);
        assert!(
            fx.try_piece_rows(&chunk_id).is_err(),
            "{label}: catalog still returned the row"
        );
        let calls = fx.hostile("only").get_range_calls();
        let err = fx.get_full("data/t.bin").await.unwrap_err();
        assert!(
            matches!(err, StorageError::Provider { .. }),
            "{label}: {err:?}"
        );
        assert_eq!(
            fx.hostile("only").get_range_calls(),
            calls,
            "{label}: a tampered row reached the member"
        );

        let deletes = fx.hostile("only").delete_calls();
        let err = fx
            .store
            .piece_deleter()
            .delete_piece(&manifest_id, 0, CancellationToken::new())
            .await
            .unwrap_err();
        assert!(matches!(err, ChunkError::Catalog(_)), "{label}: {err:?}");
        assert_eq!(
            fx.hostile("only").delete_calls(),
            deletes,
            "{label}: the deleter called the member for a tampered row"
        );
        assert!(fx.member_object("only", &row.physical_key).is_some());
        fx.sql_exec(restore);
    }

    // restored, the read works again
    let calls = fx.hostile("only").get_range_calls();
    let outcome = fx.get_full("data/t.bin").await.unwrap();
    assert_eq!(outcome.data.as_ref(), data.as_slice());
    assert_eq!(fx.hostile("only").get_range_calls(), calls + 1);
}

#[tokio::test]
async fn catalog_generation_and_upload_require_file_ref_from_blake3() {
    let fx = Fixture::new("chunk-hostile-keys-fileref", &[("only", "d1")]);
    let wrong_ref = CatalogFileRef::of_key("data/some-other.bin");
    let commit = GenerationCommit {
        file_key: "data/orphan.bin".to_owned(),
        file_ref: wrong_ref.clone(),
        base_generation: 0,
        manifest_key: ".s3drive/chunks/manifests/x/1.cbor".to_owned(),
        manifest_sha256: "0".repeat(64),
        size: 0,
        chunk_size: CHUNK_SIZE,
        head_etag: None,
        refs: Vec::new(),
        now_ms: NOW,
    };
    let outcome = fx
        .shared
        .lock()
        .unwrap()
        .write_immediate(
            |tx| -> Result<
                Result<s3drive_catalog::pool::CommitOutcome, FilesError>,
                rusqlite::Error,
            > { Ok(commit_generation(tx, commit)) },
        )
        .unwrap();
    let err = outcome.unwrap_err();
    assert!(
        matches!(err, FilesError::FileRefNotDerived { .. }),
        "{err:?}"
    );
    assert!(fx.file_row("data/orphan.bin").is_none());

    let upload = NewUpload {
        file_key: "data/upload.bin".to_owned(),
        file_ref: wrong_ref,
        base_generation: 0,
        base_etag: None,
        chunk_size: CHUNK_SIZE,
        protection: CatalogProtection::Single,
        spool_dir: None,
    };
    let outcome = fx
        .shared
        .lock()
        .unwrap()
        .write_immediate(
            |tx| -> Result<
                Result<s3drive_catalog::pool::ChunkUploadRow, UploadError>,
                rusqlite::Error,
            > { Ok(create_upload(tx, upload, NOW)) },
        )
        .unwrap();
    let err = outcome.unwrap_err();
    assert!(
        matches!(err, UploadError::FileRefNotDerived { .. }),
        "{err:?}"
    );
    assert_eq!(
        fx.sql_i64("SELECT COUNT(*) FROM chunk_uploads WHERE file_key = 'data/upload.bin'"),
        0
    );

    // a tampered chunk_files row is refused on read too
    fx.put_new("data/ok.bin", content(3, 100)).await;
    let other = CatalogFileRef::of_key("data/different.bin");
    fx.sql_exec(&format!(
        "UPDATE chunk_files SET file_ref = '{}' WHERE file_key = 'data/ok.bin'",
        other.as_str()
    ));
    let read = fx
        .shared
        .lock()
        .unwrap()
        .read_with(|conn| s3drive_catalog::pool::file_get(conn, "data/ok.bin"));
    assert!(matches!(
        read,
        Err(s3drive_catalog::pool::CatalogError::CorruptRow { .. })
    ));
}

#[tokio::test]
async fn piece_writer_adopts_its_own_object_and_never_overwrites_a_foreign_one() {
    // single member: placement is deterministic, so the expected key is known
    let fx = Fixture::new("chunk-hostile-keys-piece-writer", &[("only", "d1")]);
    let writer = PieceWriter::new(
        Arc::clone(&fx.fleet),
        Arc::clone(&fx.shared),
        Arc::clone(&fx.placement),
        fx.policy.clone(),
        fx.limits.clone(),
    )
    .unwrap();
    let cancel = CancellationToken::new();

    // 1. a foreign object under the chunk key is a collision, never overwritten
    let foreign_id = fixed_id(0x41);
    let foreign_key = raw_chunk_key(&foreign_id);
    let foreign_bytes = b"someone else's bytes".to_vec();
    let foreign_etag = fx
        .fake
        .member("only")
        .put_external(&foreign_key, &foreign_bytes);
    let payload = content(0x11, 400);
    let err = writer
        .write_chunk(
            ChunkWrite::new(foreign_id.clone(), &payload, Protection::Single),
            NOW,
            &cancel,
        )
        .await
        .unwrap_err();
    assert!(err.piece_collision().is_some(), "{err:?}");
    assert_eq!(fx.hostile("only").put_calls(), 1);
    assert_eq!(
        fx.member_object("only", &foreign_key).unwrap(),
        foreign_bytes
    );
    assert_eq!(
        fx.fake.member("only").object_etag(&foreign_key).unwrap(),
        foreign_etag
    );
    assert!(fx.piece_rows(&foreign_id.to_hex()).is_empty());
    assert!(
        !fx.chunk_row(&foreign_id.to_hex())
            .is_some_and(|row| row.ready)
    );

    // 2. our own matching bytes under the key are adopted, not re-uploaded
    let own_id = fixed_id(0x42);
    let own_key = raw_chunk_key(&own_id);
    let own_bytes = content(0x22, 500);
    let own_etag = fx.fake.member("only").put_external(&own_key, &own_bytes);
    let before_puts = fx.hostile("only").put_calls();
    let written = writer
        .write_chunk(
            ChunkWrite::new(own_id.clone(), &own_bytes, Protection::Single),
            NOW,
            &cancel,
        )
        .await
        .unwrap();
    assert_eq!(written.state, ChunkWriteState::Written);
    assert_eq!(written.bytes, 0, "adopt must not upload the bytes again");
    assert!(written.pieces[0].adopted);
    assert_eq!(fx.hostile("only").put_calls(), before_puts + 1);
    assert_eq!(
        fx.fake.member("only").object_etag(&own_key).unwrap(),
        own_etag
    );
    assert!(fx.chunk_row(&own_id.to_hex()).unwrap().ready);
    assert_eq!(fx.piece_rows(&own_id.to_hex())[0].physical_key, own_key);

    // 3. a second raw CreateNew against the same member key is refused and the
    //    original bytes survive; two PUT attempts are counted
    let store: &dyn ObjectStore = fx.hostile("only").as_ref();
    let key = storage_key("s3drive/chunks/r/cc/immutable-probe");
    let before_puts = fx.hostile("only").put_calls();
    let first = ObjectStore::put(
        store,
        PutRequest {
            key: key.clone(),
            data: bytes::Bytes::from_static(b"first"),
            condition: WriteCondition::CreateNew,
            checksum: None,
            content_type: None,
        },
        CancellationToken::new(),
    )
    .await;
    assert!(first.is_ok());
    let second = ObjectStore::put(
        store,
        PutRequest {
            key: key.clone(),
            data: bytes::Bytes::from_static(b"second"),
            condition: WriteCondition::CreateNew,
            checksum: None,
            content_type: None,
        },
        CancellationToken::new(),
    )
    .await;
    assert!(
        matches!(second, Err(StorageError::PreconditionFailed)),
        "{second:?}"
    );
    assert_eq!(fx.hostile("only").put_calls(), before_puts + 2);
    assert_eq!(
        fx.member_object("only", key.as_str()).unwrap(),
        b"first".to_vec()
    );
}

#[tokio::test]
async fn put_conditions_and_stale_base_never_overwrite() {
    let fx = Fixture::new("chunk-hostile-keys-conditions", &[("only", "d1")]);
    let first = content(0x31, 300);
    let out1 = fx.put_new("data/c.bin", first.clone()).await;
    let revision1 = revision_etag(&out1.revision);
    let row1 = fx.file_row("data/c.bin").unwrap();
    assert_eq!(row1.generation, 1);

    // a second CreateNew on an existing file is refused before planning
    let puts_before = fx.hostile("only").put_calls();
    let err = fx
        .put("data/c.bin", content(0x32, 300), WriteCondition::CreateNew)
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::PreconditionFailed), "{err:?}");
    assert_eq!(fx.hostile("only").put_calls(), puts_before);
    assert_eq!(
        fx.get_full("data/c.bin").await.unwrap().data.as_ref(),
        first.as_slice()
    );
    assert_eq!(fx.file_row("data/c.bin").unwrap().generation, 1);

    // Unconditional commits are refused outright
    let err = fx
        .put(
            "data/c.bin",
            content(0x33, 300),
            WriteCondition::Unconditional,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidRequest(_)), "{err:?}");

    // a matching revision advances the generation
    let second = content(0x34, 300);
    let out2 = fx
        .put(
            "data/c.bin",
            second.clone(),
            WriteCondition::MatchEtag(revision1.clone()),
        )
        .await
        .unwrap();
    let revision2 = revision_etag(&out2.revision);
    assert_ne!(revision1, revision2);
    assert_eq!(fx.file_row("data/c.bin").unwrap().generation, 2);

    // the stale revision is now a conflict and leaves generation 2 intact
    let err = fx
        .put(
            "data/c.bin",
            content(0x35, 300),
            WriteCondition::MatchEtag(revision1),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::PreconditionFailed), "{err:?}");
    let row2 = fx.file_row("data/c.bin").unwrap();
    assert_eq!(row2.generation, 2);
    assert_eq!(
        fx.get_full("data/c.bin").await.unwrap().data.as_ref(),
        second.as_slice()
    );

    // the control head agrees with the local generation and manifest sha
    let head = fx
        .plane
        .read_head(
            &s3drive_manifest::FileRef::of_key("data/c.bin"),
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .unwrap()
        .0;
    assert_eq!(head.generation, 2);
    assert_eq!(head.manifest_sha256, row2.manifest_sha256.unwrap());
}

#[tokio::test]
async fn piece_swap_rejects_forged_provenance_and_keeps_the_chunk_identity() {
    let fx = Fixture::new("chunk-hostile-keys-swap", &[("m1", "d1"), ("m2", "d2")]);
    let data = content(0x51, 300);
    fx.put_new("data/move.bin", data.clone()).await;
    let chunk_id = fx.refs("data/move.bin")[0].chunk_id.to_string();
    let chunk_before = fx.chunk_row(&chunk_id).unwrap();
    let file_before = fx.file_row("data/move.bin").unwrap();
    let row = fx.piece_rows(&chunk_id).remove(0);
    let target = if row.member_id == "m1" { "m2" } else { "m1" };
    let target_spec = fx.pool.member(&member(target)).unwrap().clone();
    let cat_id = CatalogChunkId::parse(&chunk_id).unwrap();
    let good_digest =
        s3drive_pool::piece_key_digest(&target_spec.prefix, &fx.pool_name, &chunk_id, None);
    let good_fingerprint = s3drive_pool::member_endpoint_fingerprint(
        target_spec.id.as_str(),
        target_spec.endpoint.as_str(),
        &target_spec.bucket,
        &target_spec.prefix,
    );
    let swap = |physical_key: String, key_digest: String, endpoint_fingerprint: String| PieceSwap {
        chunk_id: cat_id.clone(),
        piece_index: 0,
        from_member: row.member_id.clone(),
        to_member: target.to_owned(),
        physical_key,
        key_digest,
        endpoint_fingerprint,
        checksum: row.checksum.clone(),
        member_etag: Some("\"new-etag\"".to_owned()),
        member_size: Some(data.len() as u64),
        now_ms: NOW,
    };
    for (label, candidate) in [
        (
            "key outside prefix",
            swap(
                ".s3drive/chunks/evil".to_owned(),
                good_digest.clone(),
                good_fingerprint.clone(),
            ),
        ),
        (
            "wrong key digest",
            swap(
                row.physical_key.clone(),
                format!("blake3:{}", "a".repeat(64)),
                good_fingerprint.clone(),
            ),
        ),
        (
            "wrong endpoint fingerprint",
            swap(
                row.physical_key.clone(),
                good_digest.clone(),
                format!("sha256:{}", "b".repeat(64)),
            ),
        ),
    ] {
        let outcome = fx
            .shared
            .lock()
            .unwrap()
            .write_immediate(|tx| -> Result<Result<(), ChunksError>, rusqlite::Error> {
                Ok(piece_swap_member(tx, candidate))
            })
            .unwrap();
        assert!(
            matches!(outcome, Err(ChunksError::InvalidProvenance { .. })),
            "{label}: {outcome:?}"
        );
        let after = fx.piece_rows(&chunk_id).remove(0);
        assert_eq!(after.member_id, row.member_id, "{label}");
        assert_eq!(fx.chunk_row(&chunk_id).unwrap(), chunk_before, "{label}");
    }

    // a correctly derived destination row is accepted and the manifest/file
    // identity is untouched (revision does not move on a piece move)
    let outcome = fx
        .shared
        .lock()
        .unwrap()
        .write_immediate(|tx| -> Result<Result<(), ChunksError>, rusqlite::Error> {
            Ok(piece_swap_member(
                tx,
                swap(row.physical_key.clone(), good_digest, good_fingerprint),
            ))
        })
        .unwrap();
    outcome.unwrap();
    let moved = fx.piece_rows(&chunk_id);
    assert_eq!(moved[0].member_id, target);
    assert_eq!(fx.chunk_row(&chunk_id).unwrap(), chunk_before);
    let file_after = fx.file_row("data/move.bin").unwrap();
    assert_eq!(file_after.generation, file_before.generation);
    assert_eq!(file_after.manifest_sha256, file_before.manifest_sha256);
    assert_eq!(fx.refs("data/move.bin")[0].chunk_id.to_string(), chunk_id);
}

#[tokio::test]
async fn delete_conditions_refuse_none_match_and_stale_etag() {
    let fx = Fixture::new("chunk-hostile-keys-delete", &[("only", "d1")]);
    let out = fx.put_new("data/d.bin", content(0x41, 200)).await;
    let revision = revision_etag(&out.revision);

    // if-none-match is not a valid delete statement
    let condition = ReadCondition {
        if_match: None,
        if_none_match: Some(revision.clone()),
    };
    let err = fx.delete_with("data/d.bin", condition).await.unwrap_err();
    assert!(matches!(err, StorageError::InvalidRequest(_)), "{err:?}");
    assert!(
        fx.file_row("data/d.bin")
            .is_some_and(|row| !row.is_deleted())
    );

    // a stale if-match is refused and nothing is tombstoned
    let stale = etag("\"c1-0000000000000000\"");
    let condition = ReadCondition::new(Some(stale), None);
    let err = fx.delete_with("data/d.bin", condition).await.unwrap_err();
    assert!(matches!(err, StorageError::PreconditionFailed), "{err:?}");
    assert!(
        fx.file_row("data/d.bin")
            .is_some_and(|row| !row.is_deleted())
    );

    // the right etag deletes (tombstone), a second delete is NotFound
    let condition = ReadCondition::new(Some(revision), None);
    fx.delete_with("data/d.bin", condition).await.unwrap();
    assert!(
        fx.file_row("data/d.bin")
            .is_some_and(|row| row.is_deleted())
    );
    let err = fx
        .delete_with("data/d.bin", ReadCondition::unconditional())
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::NotFound { .. }), "{err:?}");
    assert!(
        fx.get_range("data/d.bin", ByteRange::open_ended(0))
            .await
            .is_err()
    );
}
