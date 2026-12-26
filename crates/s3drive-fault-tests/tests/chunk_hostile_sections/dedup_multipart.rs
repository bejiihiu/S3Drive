//! C6/C8 + hostile multipart: dedup scoping, collision/pending, spool paths
//! and the multipart lifecycle under hostile input and concurrency.

use std::path::Path;

use s3drive_chunk::{ChunkId, dedup_key_from_chain_key};
use s3drive_core::{
    Checksum, ChecksumAlgorithm, CompletedPart, PartNumber, UploadId, WriteCondition,
};
use s3drive_manifest::Protection;
use s3drive_storage::{ObjectStore, StorageError};
use sha2::{Digest as _, Sha256};

use super::support::*;

fn sha_checksum(data: &[u8]) -> Checksum {
    let digest: [u8; 32] = Sha256::digest(data).into();
    Checksum::from_digest(ChecksumAlgorithm::Sha256, &digest).unwrap()
}

fn sha256_hex(data: &[u8]) -> String {
    let digest: [u8; 32] = Sha256::digest(data).into();
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn chunk_id_of(fx: &Fixture, key: &str) -> String {
    fx.refs(key)
        .first()
        .expect("chunk ref")
        .chunk_id
        .to_string()
}

fn part(number: u32, outcome: &s3drive_storage::UploadPartOutcome) -> CompletedPart {
    CompletedPart::new(PartNumber::new(number).unwrap(), outcome.etag.clone())
}

fn spool_files(root: &Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    fn walk(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, out);
            } else {
                out.push(path);
            }
        }
    }
    walk(root, &mut out);
    out
}

fn valid_unknown_upload_id() -> UploadId {
    UploadId::new("chk1:0194f1c2-3d4e-7f60-8a9b-0c1d2e3f4a5b").unwrap()
}

#[tokio::test]
async fn dedup_off_uses_random_ids_without_a_plaintext_hash_leak() {
    let fx = Fixture::with_policy(
        "chunk-hostile-dedup-off",
        &[("only", "d1")],
        policy_with(Protection::Single, false),
    );
    let data = content(3, 300);
    fx.put_new("data/a.bin", data.clone()).await;
    fx.put_new("data/b.bin", data.clone()).await;
    let a = chunk_id_of(&fx, "data/a.bin");
    let b = chunk_id_of(&fx, "data/b.bin");
    assert_ne!(a, b, "dedup off must not share chunk ids");
    let blake = blake3::hash(&data).to_hex().to_string();
    let sha = sha256_hex(&data);
    for id in [&a, &b] {
        assert_ne!(id, &blake);
        assert_ne!(id, &sha);
    }
    assert_eq!(fx.sql_i64("SELECT COUNT(*) FROM chunks"), 2);
}

#[tokio::test]
async fn dedup_pool_reuses_keyed_ids_in_the_pool_and_differs_across_chain_keys() {
    let fx = Fixture::with_policy(
        "chunk-hostile-dedup-pool",
        &[("only", "d1")],
        policy_with(Protection::Single, true),
    );
    let data = content(5, 300);
    fx.put_new("data/a.bin", data.clone()).await;
    fx.put_new("data/b.bin", data.clone()).await;
    let keyed = ChunkId::content_keyed(&dedup_key_from_chain_key(&fx.chain_key), &data).to_hex();
    let a = chunk_id_of(&fx, "data/a.bin");
    let b = chunk_id_of(&fx, "data/b.bin");
    assert_eq!(a, keyed);
    assert_eq!(b, keyed);
    assert_eq!(
        fx.sql_i64(&format!("SELECT COUNT(*) FROM chunks WHERE id = '{keyed}'")),
        1
    );
    assert_eq!(
        fx.sql_i64(&format!(
            "SELECT COUNT(*) FROM chunk_pieces WHERE chunk_id = '{keyed}'"
        )),
        1
    );
    assert_eq!(
        fx.sql_i64(&format!(
            "SELECT COUNT(*) FROM chunk_refs WHERE chunk_id = '{keyed}'"
        )),
        2
    );

    // another chain key derives another dedup key, so the same bytes get a
    // different id and no cross-pool sharing exists
    let plans = vec![MemberPlan::new("only", "d1")];
    let other = Fixture::with_plans(
        "chunk-hostile-dedup-pool-other",
        plans,
        policy_with(Protection::Single, true),
        [0x99; 32],
    );
    other.put_new("data/a.bin", data.clone()).await;
    let other_id = chunk_id_of(&other, "data/a.bin");
    let other_keyed =
        ChunkId::content_keyed(&dedup_key_from_chain_key(&other.chain_key), &data).to_hex();
    assert_eq!(other_id, other_keyed);
    assert_ne!(other_id, keyed);
}

#[tokio::test]
async fn dedup_collision_refuses_and_a_pending_row_is_a_miss() {
    // collision: the keyed id already names a ready chunk with another checksum
    let fx = Fixture::with_policy(
        "chunk-hostile-dedup-collision",
        &[("only", "d1")],
        policy_with(Protection::Single, true),
    );
    let data = content(7, 300);
    fx.put_new("data/a.bin", data.clone()).await;
    let keyed = chunk_id_of(&fx, "data/a.bin");
    let other_digest: [u8; 32] = Sha256::digest(b"different content").into();
    let other_checksum = format!(
        "sha256:{}",
        s3drive_core::encoding::base64_encode(&other_digest)
    );
    fx.sql_exec(&format!(
        "UPDATE chunks SET checksum = '{other_checksum}' WHERE id = '{keyed}'"
    ));
    let before_puts = fx.hostile("only").put_calls();
    let err = fx
        .put("data/b.bin", data.clone(), WriteCondition::CreateNew)
        .await;
    assert!(err.is_err(), "a dedup collision must be refused: {err:?}");
    assert!(fx.file_row("data/b.bin").is_none());
    assert_eq!(
        fx.hostile("only").put_calls(),
        before_puts,
        "a collision must be refused before uploading bytes"
    );

    // pending: a not-ready row with the keyed id is a dedup miss (random id)
    let fx = Fixture::with_policy(
        "chunk-hostile-dedup-pending",
        &[("only", "d1")],
        policy_with(Protection::Single, true),
    );
    fx.put_new("data/p.bin", data.clone()).await;
    let keyed = chunk_id_of(&fx, "data/p.bin");
    fx.sql_exec(&format!("UPDATE chunks SET ready = 0 WHERE id = '{keyed}'"));
    fx.put_new("data/p2.bin", data.clone()).await;
    let second = chunk_id_of(&fx, "data/p2.bin");
    assert_ne!(second, keyed, "a pending dedup row must not be reused");
    assert!(fx.chunk_row(&second).unwrap().ready);
    assert!(!fx.chunk_row(&keyed).unwrap().ready);
    assert_eq!(fx.sql_i64("SELECT COUNT(*) FROM chunks"), 2);
}

#[tokio::test]
async fn hostile_upload_ids_never_become_spool_paths() {
    let fx = Fixture::new("chunk-hostile-multipart-ids", &[("only", "d1")]);
    let key = "data/mp.bin";
    let upload_id = fx.create_multipart(key).await.unwrap();
    let spool_root = fx.dir.join("spool");
    let _ = &spool_root;
    // create_multipart made one sanitized directory with no colon in its name
    let entries: Vec<String> = std::fs::read_dir(&spool_root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(entries.len(), 1);
    assert!(entries[0].starts_with("chk1_"));
    assert!(!entries[0].contains(':'));
    let original_entries = entries.clone();

    let hostile: Vec<String> = vec![
        "chk1:../../escape".to_owned(),
        "chk1:0194f1c2-3d4e-7f60-8a9b-0c1d2e3f4a5b/..".to_owned(),
        "chk1:0194F1C2-3D4E-7F60-8A9B-0C1D2E3F4A5B".to_owned(),
        "chk1:0194f1c2-3d4e-4f60-8a9b-0c1d2e3f4a5b".to_owned(),
        "chk1:zz94f1c2-3d4e-7f60-8a9b-0c1d2e3f4a5b".to_owned(),
        "chk1:0194f1c2-3d4e-7f60-8a9b-0c1d2e3f4a5b0".to_owned(),
        "chk1:0194f1c2-3d4e-7f60-0a9b-0c1d2e3f4a5b".to_owned(),
        "chk1:0194f1c2-3d4e-7f60-8a9b-0c1d2e3f4a5b\\".to_owned(),
        "prefix0194f1c2-3d4e-7f60-8a9b-0c1d2e3f4a5b".to_owned(),
        "chk1:".to_owned(),
        format!("chk1:{}", "a".repeat(4000)),
    ];
    let dummy_part = CompletedPart::new(PartNumber::new(1).unwrap(), etag("p-0000000000000000"));
    for raw in &hostile {
        let id = UploadId::new(raw).unwrap();
        let err = fx
            .upload_part(key, &id, 1, b"x".to_vec(), None)
            .await
            .unwrap_err();
        assert!(
            matches!(err, StorageError::InvalidRequest(_)),
            "upload {raw:?}: {err:?}"
        );

        let mut request = s3drive_storage::CompleteMultipartRequest::new(
            storage_key(key),
            id.clone(),
            vec![dummy_part.clone()],
        );
        request.condition = WriteCondition::CreateNew;
        let err = fx
            .store
            .complete_multipart(request, tokio_util::sync::CancellationToken::new())
            .await
            .unwrap_err();
        assert!(
            matches!(err, StorageError::InvalidRequest(_)),
            "complete {raw:?}: {err:?}"
        );

        let err = fx.abort_multipart(key, &id).await.unwrap_err();
        assert!(
            matches!(err, StorageError::InvalidRequest(_)),
            "abort {raw:?}: {err:?}"
        );

        let err = fx.list_parts(key, &id).await.unwrap_err();
        assert!(
            matches!(err, StorageError::InvalidRequest(_)),
            "list {raw:?}: {err:?}"
        );
    }
    assert!(UploadId::new("chk1:\u{0001}").is_err());

    // nothing escaped, and the one valid upload is still the only spool dir
    assert!(!fx.dir.join("escape").exists());
    let entries: Vec<String> = std::fs::read_dir(&spool_root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(entries, original_entries);

    // a well-formed unknown id is NoSuchUpload, not a panic or path error
    let unknown = valid_unknown_upload_id();
    let err = fx
        .upload_part(key, &unknown, 1, b"x".to_vec(), None)
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::NoSuchUpload(_)), "{err:?}");
    let err = fx.list_parts(key, &unknown).await.unwrap_err();
    assert!(matches!(err, StorageError::NoSuchUpload(_)), "{err:?}");
    fx.abort_multipart(key, &unknown).await.unwrap();

    // aborting the real open upload cleans the spool directory and rows
    fx.upload_part(key, &upload_id, 1, b"hello".to_vec(), None)
        .await
        .unwrap();
    fx.abort_multipart(key, &upload_id).await.unwrap();
    let err = fx.list_parts(key, &upload_id).await.unwrap_err();
    assert!(matches!(err, StorageError::NoSuchUpload(_)), "{err:?}");
    fx.abort_multipart(key, &upload_id).await.unwrap();
    assert_eq!(std::fs::read_dir(&spool_root).unwrap().count(), 0);
    assert!(spool_files(&spool_root).is_empty());
}

#[tokio::test]
async fn multipart_out_of_order_holes_checksums_and_conditions() {
    let fx = Fixture::new("chunk-hostile-multipart-cycle", &[("only", "d1")]);
    let key = "data/mp.bin";
    let a = content(1, 100);
    let b = content(2, 120);

    // a hole at complete is refused and the upload is cleaned up
    let upload = fx.create_multipart(key).await.unwrap();
    let p2 = fx
        .upload_part(key, &upload, 2, b.clone(), None)
        .await
        .unwrap();
    let listed = fx.list_parts(key, &upload).await.unwrap();
    assert_eq!(listed.parts.len(), 1);
    assert_eq!(listed.parts[0].part_number.get(), 2);
    let err = fx
        .complete_multipart(
            key,
            &upload,
            vec![part(2, &p2)],
            WriteCondition::CreateNew,
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidRequest(_)), "{err:?}");
    assert!(fx.get_full(key).await.is_err());
    assert!(fx.list_uploads(None).await.unwrap().uploads.is_empty());

    // out-of-order parts arrive, then complete produces part1 || part2 and the
    // repeated complete is the lost-answer idempotent response
    let key2 = "data/mp2.bin";
    let upload2 = fx.create_multipart(key2).await.unwrap();
    let p2 = fx
        .upload_part(key2, &upload2, 2, b.clone(), None)
        .await
        .unwrap();
    let p1 = fx
        .upload_part(key2, &upload2, 1, a.clone(), None)
        .await
        .unwrap();
    let parts = vec![part(1, &p1), part(2, &p2)];
    let done = fx
        .complete_multipart(
            key2,
            &upload2,
            parts.clone(),
            WriteCondition::CreateNew,
            None,
        )
        .await
        .unwrap();
    let full = fx.get_full(key2).await.unwrap();
    let mut expected = a.clone();
    expected.extend_from_slice(&b);
    assert_eq!(full.data.as_ref(), expected.as_slice());
    let again = fx
        .complete_multipart(key2, &upload2, parts, WriteCondition::CreateNew, None)
        .await
        .unwrap();
    assert_eq!(again.revision, done.revision);
    assert_eq!(
        fx.get_full(key2).await.unwrap().data.as_ref(),
        expected.as_slice()
    );
    let err = fx.list_parts(key2, &upload2).await.unwrap_err();
    assert!(matches!(err, StorageError::NoSuchUpload(_)), "{err:?}");

    // checksum shapes: a wrong SHA-256 is refused, an unsupported algorithm
    // and an empty part are invalid requests; nothing lands in the spool
    let key3 = "data/mp3.bin";
    let upload3 = fx.create_multipart(key3).await.unwrap();
    let wrong = sha_checksum(b"not the part bytes");
    let err = fx
        .upload_part(key3, &upload3, 1, a.clone(), Some(wrong))
        .await
        .unwrap_err();
    assert!(
        matches!(err, StorageError::ChecksumMismatch { .. }),
        "{err:?}"
    );
    let crc = Checksum::from_digest(ChecksumAlgorithm::Crc32, &[0_u8; 4]).unwrap();
    let err = fx
        .upload_part(key3, &upload3, 1, a.clone(), Some(crc))
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidRequest(_)), "{err:?}");
    let err = fx
        .upload_part(key3, &upload3, 1, Vec::new(), None)
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidRequest(_)), "{err:?}");
    assert!(PartNumber::new(0).is_err());
    assert!(PartNumber::new(10_001).is_err());
    assert!(spool_files(&fx.dir.join("spool")).is_empty());

    // complete with no parts, an unconditional condition, or a wrong etag
    let err = fx
        .complete_multipart(key3, &upload3, Vec::new(), WriteCondition::CreateNew, None)
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidRequest(_)), "{err:?}");
    let p3 = fx
        .upload_part(key3, &upload3, 1, a.clone(), None)
        .await
        .unwrap();
    let err = fx
        .complete_multipart(
            key3,
            &upload3,
            vec![part(1, &p3)],
            WriteCondition::Unconditional,
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidRequest(_)), "{err:?}");
    fx.abort_multipart(key3, &upload3).await.unwrap();

    let key4 = "data/mp4.bin";
    let upload4 = fx.create_multipart(key4).await.unwrap();
    let p4 = fx
        .upload_part(key4, &upload4, 1, a.clone(), None)
        .await
        .unwrap();
    let err = fx
        .complete_multipart(
            key4,
            &upload4,
            vec![part(1, &p4)],
            WriteCondition::MatchEtag(etag("\"c1-0000000000000000\"")),
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::PreconditionFailed), "{err:?}");

    // CreateNew on an existing file is a precondition failure and keeps the
    // existing bytes intact; the upload is forgotten afterwards
    let existing = content(4, 50);
    fx.put_new(key4, existing.clone()).await;
    let upload4b = fx.create_multipart(key4).await.unwrap();
    let p = fx
        .upload_part(key4, &upload4b, 1, a.clone(), None)
        .await
        .unwrap();
    let err = fx
        .complete_multipart(
            key4,
            &upload4b,
            vec![part(1, &p)],
            WriteCondition::CreateNew,
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::PreconditionFailed), "{err:?}");
    assert_eq!(
        fx.get_full(key4).await.unwrap().data.as_ref(),
        existing.as_slice()
    );
    assert!(fx.list_uploads(None).await.unwrap().uploads.is_empty());
    let err = fx
        .upload_part(key4, &upload4b, 2, b.clone(), None)
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::NoSuchUpload(_)), "{err:?}");

    // composite checksum mismatch cleans the upload
    let key5 = "data/mp5.bin";
    let upload5 = fx.create_multipart(key5).await.unwrap();
    let p5 = fx
        .upload_part(key5, &upload5, 1, a.clone(), None)
        .await
        .unwrap();
    let err = fx
        .complete_multipart(
            key5,
            &upload5,
            vec![part(1, &p5)],
            WriteCondition::CreateNew,
            Some(sha_checksum(b"wrong composite")),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, StorageError::ChecksumMismatch { .. }),
        "{err:?}"
    );
    assert!(fx.get_full(key5).await.is_err());
    assert!(fx.list_uploads(None).await.unwrap().uploads.is_empty());
    assert!(spool_files(&fx.dir.join("spool")).is_empty());

    // abort with another key is refused; the upload stays open
    let key6 = "data/mp6.bin";
    let key7 = "data/mp7.bin";
    let upload6 = fx.create_multipart(key6).await.unwrap();
    let upload7 = fx.create_multipart(key7).await.unwrap();
    let err = fx.abort_multipart(key6, &upload7).await.unwrap_err();
    assert!(matches!(err, StorageError::InvalidRequest(_)), "{err:?}");
    assert!(fx.list_parts(key7, &upload7).await.is_ok());
    let err = fx
        .upload_part(key6, &upload7, 1, a, None)
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidRequest(_)), "{err:?}");
    fx.abort_multipart(key6, &upload6).await.unwrap();
    fx.abort_multipart(key7, &upload7).await.unwrap();
}

#[tokio::test]
async fn concurrent_part_upload_complete_and_abort_keep_file_invariants() {
    let fx = Fixture::new("chunk-hostile-multipart-race", &[("only", "d1")]);
    let d1 = content(1, 90);
    let d2 = content(2, 110);
    let mut joined = d1.clone();
    joined.extend_from_slice(&d2);

    let key = "data/race.bin";
    let upload = fx.create_multipart(key).await.unwrap();
    let (a, b) = tokio::join!(
        fx.upload_part(key, &upload, 1, d1.clone(), None),
        fx.upload_part(key, &upload, 2, d2.clone(), None),
    );
    let p1 = a.unwrap();
    let p2 = b.unwrap();
    fx.complete_multipart(
        key,
        &upload,
        vec![part(1, &p1), part(2, &p2)],
        WriteCondition::CreateNew,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        fx.get_full(key).await.unwrap().data.as_ref(),
        joined.as_slice()
    );

    for round in 0..3 {
        let key = format!("data/race-abort-{round}.bin");
        let upload = fx.create_multipart(&key).await.unwrap();
        let p = fx
            .upload_part(&key, &upload, 1, d1.clone(), None)
            .await
            .unwrap();
        let (completed, aborted) = tokio::join!(
            fx.complete_multipart(
                &key,
                &upload,
                vec![part(1, &p)],
                WriteCondition::CreateNew,
                None
            ),
            fx.abort_multipart(&key, &upload),
        );
        aborted.unwrap();
        match completed {
            Ok(_) => {
                let outcome = fx.get_full(&key).await.unwrap();
                assert_eq!(outcome.data.as_ref(), d1.as_slice());
            }
            Err(error) => {
                assert!(
                    matches!(
                        error,
                        StorageError::NoSuchUpload(_) | StorageError::InvalidRequest(_)
                    ),
                    "round {round}: {error:?}"
                );
                assert!(fx.get_full(&key).await.is_err());
            }
        }
        // no upload row is left open and no spool file survives
        assert!(fx.list_uploads(None).await.unwrap().uploads.is_empty());
    }
    assert!(spool_files(&fx.dir.join("spool")).is_empty());

    // a member failure during part finalization keeps the upload open; a
    // re-sent part and complete finish the file
    let key = "data/race-retry.bin";
    let upload = fx.create_multipart(key).await.unwrap();
    let full_chunk = content(1, CHUNK_SIZE as usize);
    fx.set_write("only", WriteMode::Unavailable);
    let err = fx
        .upload_part(key, &upload, 1, full_chunk.clone(), None)
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::Unavailable { .. }), "{err:?}");
    fx.reset_modes("only");
    let listed = fx.list_uploads(Some("data/race-retry")).await.unwrap();
    assert_eq!(listed.uploads.len(), 1);
    let p = fx
        .upload_part(key, &upload, 1, full_chunk.clone(), None)
        .await
        .unwrap();
    fx.complete_multipart(
        key,
        &upload,
        vec![part(1, &p)],
        WriteCondition::CreateNew,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        fx.get_full(key).await.unwrap().data.as_ref(),
        full_chunk.as_slice()
    );
}

#[cfg(windows)]
#[tokio::test]
async fn a_junction_in_the_spool_is_refused_and_nothing_is_written_outside() {
    let fx = Fixture::new("chunk-hostile-multipart-junction", &[("only", "d1")]);
    let key = "data/junction.bin";
    let upload = fx.create_multipart(key).await.unwrap();
    let spool_root = fx.dir.join("spool");
    let raw = upload
        .as_str()
        .strip_prefix("chk1:")
        .unwrap()
        .replace('-', "");
    let upload_dir = spool_root.join(format!("chk1_{raw}"));
    assert!(upload_dir.exists());
    std::fs::remove_dir_all(&upload_dir).unwrap();
    let outside = fx.dir.join("outside-target");
    std::fs::create_dir_all(&outside).unwrap();
    let status = std::process::Command::new("cmd")
        .args(["/C", "mklink", "/J"])
        .arg(&upload_dir)
        .arg(&outside)
        .status()
        .unwrap();
    assert!(status.success(), "could not create a junction for the test");
    let err = fx
        .upload_part(key, &upload, 1, b"payload".to_vec(), None)
        .await
        .unwrap_err();
    assert!(
        !matches!(err, StorageError::Cancelled),
        "a junction must be refused, not ignored: {err:?}"
    );
    assert_eq!(
        std::fs::read_dir(&outside).unwrap().count(),
        0,
        "bytes were written outside the spool through a junction"
    );
    let _ = std::process::Command::new("cmd")
        .args(["/C", "rmdir"])
        .arg(&upload_dir)
        .status();
}

#[tokio::test]
async fn spool_part_resend_is_idempotent_and_cleanup_leaves_no_files() {
    let fx = Fixture::new("chunk-hostile-multipart-spool-trail", &[("only", "d1")]);
    let key = "data/spool.bin";
    let upload = fx.create_multipart(key).await.unwrap();
    let first = fx
        .upload_part(key, &upload, 1, content(1, 40), None)
        .await
        .unwrap();
    let resent = fx
        .upload_part(key, &upload, 1, content(9, 40), None)
        .await
        .unwrap();
    assert_eq!(
        first.etag, resent.etag,
        "a consumed part answers with its recorded facts"
    );
    let files = spool_files(&fx.dir.join("spool"));
    assert!(
        files
            .iter()
            .all(|path| !path.to_string_lossy().contains(".tmp"))
    );
    let second = fx
        .upload_part(key, &upload, 2, content(2, 40), None)
        .await
        .unwrap();
    fx.complete_multipart(
        key,
        &upload,
        vec![part(1, &first), part(2, &second)],
        WriteCondition::CreateNew,
        None,
    )
    .await
    .unwrap();
    assert!(spool_files(&fx.dir.join("spool")).is_empty());
    let mut expected = content(1, 40);
    expected.extend_from_slice(&content(2, 40));
    assert_eq!(
        fx.get_full(key).await.unwrap().data.as_ref(),
        expected.as_slice()
    );
}
