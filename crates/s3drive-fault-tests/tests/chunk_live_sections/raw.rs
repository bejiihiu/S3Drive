use crate::chunk_live_support::*;
use crate::*;

use s3drive_catalog::pool::model::{ChunkEncoding as CatalogEncoding, PieceState};
use s3drive_core::{ByteRange, ReadCondition, WriteCondition};
use s3drive_manifest::{FileRef, Protection};
use s3drive_storage::{HeadRequest, ListRequest, ObjectStore, StorageError};

// ---------------------------------------------------------------------------
// (a) single member: raw put/head/range, CoW overwrite, copy, list, delete
// ---------------------------------------------------------------------------

#[tokio::test]
async fn raw_single_member_roundtrips_cow_copy_list_delete() {
    let Some(env) = LiveEnv::load() else {
        return;
    };
    let world = LiveWorld::open(
        env,
        "raw-single",
        &[("m0", "d0")],
        policy(Protection::Single),
        None,
    )
    .await;

    const KEY: &str = "media/data.bin";
    const COPY: &str = "media/copy.bin";
    const EMPTY: &str = "empty.bin";
    // two full 4 MiB chunks and a short tail: ~8 MiB, several chunks, no giants
    let tail = 12_345usize;
    let len = 2 * CHUNK + tail;
    let data = content(1, len);

    let first = world.put_new(KEY, data.clone()).await;
    assert_eq!(first.key.as_str(), KEY);
    assert_eq!(first.size, len as u64);
    let rev1 = rev_etag(&first.revision);
    assert_revision_generation(&first.revision, 1);

    let head = world.head_meta(KEY).await.unwrap();
    assert_eq!(head.size, len as u64);
    assert_eq!(head.revision.etag.as_ref(), Some(&rev1));
    assert!(
        head.last_modified.is_some(),
        "the live member reports Last-Modified on HEAD"
    );
    let stale_etag = Etag::new("\"c1-0000000000000000\"").unwrap();
    assert!(
        world
            .store()
            .head(
                HeadRequest {
                    key: key(KEY),
                    condition: read_cond(&rev1),
                },
                token(),
            )
            .await
            .is_ok()
    );
    assert_precondition(
        world
            .store()
            .head(
                HeadRequest {
                    key: key(KEY),
                    condition: read_cond(&stale_etag),
                },
                token(),
            )
            .await,
        "head with a stale read condition",
    );

    let row = world.file_row(KEY).expect("file row after put");
    assert_eq!(row.generation, 1);
    assert_eq!(row.size, len as u64);
    assert!(!row.is_deleted());
    let refs = world.refs(KEY, 1);
    assert_eq!(refs.len(), 3, "two full chunks and the short tail");
    assert_eq!(
        refs.iter()
            .map(|reference| reference.size)
            .collect::<Vec<_>>(),
        vec![CHUNK as u64, CHUNK as u64, tail as u64]
    );
    for (position, reference) in refs.iter().enumerate() {
        assert_eq!(reference.chunk_index as usize, position);
        let chunk = world
            .chunk(reference.chunk_id.as_str())
            .expect("chunk row for every ref");
        assert!(chunk.ready, "chunk {} must be ready", reference.chunk_id);
        assert_eq!(chunk.encoding, CatalogEncoding::Raw);
        let pieces = world.pieces_of(reference.chunk_id.as_str());
        assert_eq!(pieces.len(), 1, "single stores one raw piece per chunk");
        assert_eq!(pieces[0].state, PieceState::Present);
        assert_eq!(pieces[0].member_id, "m0");
        assert_eq!(
            pieces[0].physical_key,
            raw_piece_key(reference.chunk_id.as_str())
        );
    }
    assert_eq!(world.count_chunk_rows(), 3);
    assert_eq!(world.count_piece_rows(), 3);
    assert_eq!(world.indexed_used("m0"), len as u64);
    let mut expected_keys: Vec<String> = refs
        .iter()
        .map(|reference| raw_piece_key(reference.chunk_id.as_str()))
        .collect();
    expected_keys.sort();
    assert_eq!(world.data_keys("m0").await, expected_keys);

    // --- ranges: start, boundary-crossing middle, tail, whole, EOF, past-EOF ---
    let start = world
        .get_range(KEY, ByteRange::from_start_len(0, MIB as u64).unwrap())
        .await
        .unwrap();
    assert_eq!(&start.data[..], &data[..MIB]);
    assert_eq!(start.revision.etag.as_ref(), Some(&rev1));
    assert_eq!(start.total_size, Some(len as u64));

    let middle_offset = (CHUNK - 500) as u64;
    let middle = world
        .get_range(
            KEY,
            ByteRange::from_start_len(middle_offset, 1_000).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        &middle.data[..],
        &data[middle_offset as usize..middle_offset as usize + 1_000]
    );

    let tail_len = 2 * MIB + 7;
    let tail_offset = len - tail_len;
    let tail_out = world
        .get_range(
            KEY,
            ByteRange::from_start_len(tail_offset as u64, tail_len as u64).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(&tail_out.data[..], &data[tail_offset..]);

    let whole = world
        .get_range_cond(
            KEY,
            ByteRange::open_ended(0),
            read_cond(&rev1),
            Some(sha256_checksum(&data)),
        )
        .await
        .unwrap();
    assert_eq!(&whole.data[..], &data[..]);
    assert_eq!(whole.total_size, Some(len as u64));
    assert_eq!(
        whole.checksum, None,
        "the chunk store does not echo a checksum on a range"
    );

    match world
        .get_range_cond(
            KEY,
            ByteRange::open_ended(0),
            ReadCondition::unconditional(),
            Some(sha256_checksum(b"not the file")),
        )
        .await
    {
        Err(StorageError::ChecksumMismatch { .. }) => {}
        other => panic!("a wrong expected checksum on the whole file must fail: {other:?}"),
    }
    match world
        .get_range_cond(
            KEY,
            ByteRange::from_start_len(0, 10).unwrap(),
            ReadCondition::unconditional(),
            Some(sha256_checksum(&data)),
        )
        .await
    {
        Err(StorageError::InvalidRequest(_)) => {}
        other => panic!("expected_checksum on a partial range must be refused: {other:?}"),
    }

    let at_eof = world
        .get_range(KEY, ByteRange::open_ended(len as u64))
        .await
        .unwrap();
    assert!(
        at_eof.data.is_empty(),
        "range at EOF is empty, not an error"
    );
    assert_eq!(at_eof.total_size, Some(len as u64));
    let past_eof = world
        .get_range(KEY, ByteRange::open_ended(len as u64 + 123))
        .await
        .unwrap();
    assert!(past_eof.data.is_empty(), "range past EOF is empty");
    assert_precondition(
        world
            .get_range_cond(KEY, ByteRange::open_ended(0), read_cond(&stale_etag), None)
            .await,
        "a range read with a stale revision",
    );
    match world
        .get_range("missing/never.bin", ByteRange::open_ended(0))
        .await
    {
        Err(StorageError::NotFound { .. }) => {}
        other => panic!("a missing key must be NotFound: {other:?}"),
    }

    // a second whole read is served from the verified block cache
    let before = world.store().cache_stats();
    let again = world.get_full(KEY).await.unwrap();
    assert_eq!(again, data);
    let after = world.store().cache_stats();
    assert!(
        after.hits > before.hits,
        "a second whole read must hit the block cache: before={before:?} after={after:?}"
    );

    // --- zero-byte file: one manifest, no chunks, no pieces ---
    let empty = world.put_new(EMPTY, Vec::new()).await;
    assert_eq!(empty.size, 0);
    assert_revision_generation(&empty.revision, 1);
    let empty_read = world
        .get_range(EMPTY, ByteRange::open_ended(0))
        .await
        .unwrap();
    assert!(empty_read.data.is_empty());
    assert_eq!(empty_read.total_size, Some(0));
    let empty_checked = world
        .get_range_cond(
            EMPTY,
            ByteRange::open_ended(0),
            ReadCondition::unconditional(),
            Some(sha256_checksum(b"")),
        )
        .await
        .unwrap();
    assert!(empty_checked.data.is_empty());
    assert!(
        world.refs(EMPTY, 1).is_empty(),
        "a zero-byte file has no chunks"
    );
    assert_eq!(
        world.count_chunk_rows(),
        3,
        "zero-byte file adds no chunk row"
    );

    // --- CoW overwrite: only the changed tail chunk is uploaded ---
    let mut data2 = data.clone();
    for byte in &mut data2[len - 100..] {
        *byte ^= 0x5A;
    }
    let old_chunk_ids: Vec<String> = refs
        .iter()
        .map(|reference| reference.chunk_id.as_str().to_owned())
        .collect();
    let old_chunks = world.count_chunk_rows();
    let old_pieces = world.count_piece_rows();
    let old_objects = world.data_keys("m0").await.len();
    let old_used = world.indexed_used("m0");

    let second = world
        .put_cond(KEY, data2.clone(), match_etag(&rev1))
        .await
        .unwrap();
    assert_eq!(second.size, len as u64);
    let rev2 = rev_etag(&second.revision);
    assert_ne!(rev1, rev2, "a new generation must be a new revision");
    assert_revision_generation(&second.revision, 2);
    let refs2 = world.refs(KEY, 2);
    let new_chunk_ids: Vec<String> = refs2
        .iter()
        .map(|reference| reference.chunk_id.as_str().to_owned())
        .collect();
    assert_eq!(refs2.len(), 3);
    assert_eq!(
        new_chunk_ids[0], old_chunk_ids[0],
        "chunk 0 must be reused by CoW"
    );
    assert_eq!(
        new_chunk_ids[1], old_chunk_ids[1],
        "chunk 1 must be reused by CoW"
    );
    assert_ne!(
        new_chunk_ids[2], old_chunk_ids[2],
        "the changed tail is a new chunk"
    );
    assert_eq!(
        world.count_chunk_rows(),
        old_chunks + 1,
        "CoW uploads only the changed chunk"
    );
    assert_eq!(world.count_piece_rows(), old_pieces + 1);
    assert_eq!(
        world.data_keys("m0").await.len(),
        old_objects + 1,
        "exactly one new piece object lands on the member"
    );
    assert_eq!(
        world.indexed_used("m0"),
        old_used + tail as u64,
        "the ledger adds only the changed chunk's bytes"
    );
    assert_precondition(
        world.put_cond(KEY, data.clone(), match_etag(&rev1)).await,
        "a write against the superseded revision",
    );
    assert_precondition(
        world
            .get_range_cond(KEY, ByteRange::open_ended(0), read_cond(&rev1), None)
            .await,
        "a read with the superseded revision",
    );
    assert_eq!(world.get_full(KEY).await.unwrap(), data2);
    let cross = world
        .get_range(
            KEY,
            ByteRange::from_start_len(CHUNK as u64 - 16, 64).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(&cross.data[..], &data2[CHUNK - 16..CHUNK - 16 + 64]);

    // --- copy: ref clone, no bytes moved ---
    let pieces_before_copy = world.count_piece_rows();
    let chunks_before_copy = world.count_chunk_rows();
    let objects_before_copy = world.data_keys("m0").await.len();
    let copied = world
        .copy_cond(KEY, COPY, read_cond(&rev2), WriteCondition::CreateNew)
        .await
        .unwrap();
    assert_eq!(copied.key.as_str(), COPY);
    assert_revision_generation(&copied.revision, 1);
    assert_eq!(
        world.count_piece_rows(),
        pieces_before_copy,
        "copy moves no bytes"
    );
    assert_eq!(world.count_chunk_rows(), chunks_before_copy);
    assert_eq!(world.data_keys("m0").await.len(), objects_before_copy);
    assert_eq!(world.get_full(COPY).await.unwrap(), data2);
    let copy_ids: Vec<String> = world
        .refs(COPY, 1)
        .iter()
        .map(|reference| reference.chunk_id.as_str().to_owned())
        .collect();
    assert_eq!(copy_ids, new_chunk_ids, "copy shares the source chunk ids");
    assert_precondition(
        world
            .copy_cond(
                KEY,
                COPY,
                ReadCondition::unconditional(),
                WriteCondition::CreateNew,
            )
            .await,
        "a create-only copy onto an existing destination",
    );
    assert_precondition(
        world
            .copy_cond(
                KEY,
                "media/never.bin",
                read_cond(&rev1),
                WriteCondition::CreateNew,
            )
            .await,
        "a copy with a stale source revision",
    );
    assert!(
        world.file_row("media/never.bin").is_none(),
        "the refused copy must not create a destination row"
    );

    // --- listing: delimiter, prefix, keyset pagination ---
    let docs_a = world.put_new("docs/a.txt", b"alpha".to_vec()).await;
    let docs_b = world.put_new("docs/b.txt", b"bravo-bytes".to_vec()).await;
    let other_c = world.put_new("other/c.txt", b"charlie".to_vec()).await;

    let top = world
        .list(ListRequest {
            prefix: String::new(),
            delimiter: Some("/".to_owned()),
            max_keys: 100,
            continuation_token: None,
        })
        .await
        .unwrap();
    let mut common = top.common_prefixes.clone();
    common.sort();
    assert_eq!(
        common,
        vec!["docs/".to_owned(), "media/".to_owned(), "other/".to_owned()]
    );
    assert_eq!(
        top.entries
            .iter()
            .map(|entry| entry.key.as_str())
            .collect::<Vec<_>>(),
        vec![EMPTY],
        "a delimiter collapses directories and keeps the top-level file"
    );

    let docs = world.list(ListRequest::new("docs/")).await.unwrap();
    let doc_keys: Vec<&str> = docs
        .entries
        .iter()
        .map(|entry| entry.key.as_str())
        .collect();
    assert_eq!(doc_keys, vec!["docs/a.txt", "docs/b.txt"]);
    assert_eq!(docs.entries[0].size, 5);
    assert_eq!(
        docs.entries[0].revision.etag.as_ref(),
        docs_a.revision.etag.as_ref()
    );
    assert_eq!(docs.entries[1].size, 11);
    assert_eq!(
        docs.entries[1].revision.etag.as_ref(),
        docs_b.revision.etag.as_ref()
    );
    assert_eq!(
        world.head_meta("other/c.txt").await.unwrap().size,
        other_c.size
    );

    let mut seen = Vec::new();
    let mut next_token: Option<String> = None;
    let mut pages = 0usize;
    loop {
        let page = world
            .list(ListRequest {
                prefix: "media/".to_owned(),
                delimiter: None,
                max_keys: 1,
                continuation_token: next_token.clone(),
            })
            .await
            .unwrap();
        pages += 1;
        seen.extend(
            page.entries
                .iter()
                .map(|entry| entry.key.as_str().to_owned()),
        );
        match (page.is_truncated, page.next_continuation_token) {
            (true, Some(next)) => next_token = Some(next),
            _ => break,
        }
        assert!(pages < 10, "keyset pagination must terminate");
    }
    assert_eq!(
        seen,
        vec!["media/copy.bin".to_owned(), "media/data.bin".to_owned()]
    );
    assert_eq!(pages, 2, "two keys at one key per page is two pages");

    // --- delete: stale condition refused, current etag tombstones, head/read NotFound ---
    let objects_after_puts = world.data_keys("m0").await.len();
    let row_before_delete = world.file_row(KEY).unwrap();
    assert_precondition(
        world.delete_cond(KEY, read_cond(&stale_etag)).await,
        "a delete with a stale revision",
    );
    assert!(
        world.head_meta(KEY).await.is_ok(),
        "the refused delete must leave the file alive"
    );
    world.delete_cond(KEY, read_cond(&rev2)).await.unwrap();
    match world.head_meta(KEY).await {
        Err(StorageError::NotFound { .. }) => {}
        other => panic!("a deleted file must be NotFound on head: {other:?}"),
    }
    match world.get_full(KEY).await {
        Err(StorageError::NotFound { .. }) => {}
        other => panic!("a deleted file must be NotFound on read: {other:?}"),
    }
    let tomb = world.file_row(KEY).unwrap();
    assert!(tomb.is_deleted(), "delete tombstones the file row");
    assert_eq!(tomb.generation, row_before_delete.generation + 1);
    let (deleted_head, _) = world
        .plane()
        .read_head(&FileRef::of_key(KEY), token())
        .await
        .unwrap()
        .expect("a deleted head exists on the control member");
    assert!(deleted_head.deleted);
    assert_eq!(deleted_head.generation, tomb.generation);
    assert_eq!(
        world.data_keys("m0").await.len(),
        objects_after_puts,
        "file delete leaves chunk bytes for GC"
    );
    let media = world.list(ListRequest::new("media/")).await.unwrap();
    assert_eq!(
        media
            .entries
            .iter()
            .map(|entry| entry.key.as_str())
            .collect::<Vec<_>>(),
        vec!["media/copy.bin"],
        "a deleted key disappears from the listing"
    );
    world
        .delete_cond(EMPTY, read_cond(&rev_etag(&empty.revision)))
        .await
        .unwrap();
    match world
        .delete_cond(EMPTY, ReadCondition::unconditional())
        .await
    {
        Err(StorageError::NotFound { .. }) => {}
        other => panic!("deleting an already tombstoned key must be NotFound: {other:?}"),
    }

    world.cleanup().await;
}
