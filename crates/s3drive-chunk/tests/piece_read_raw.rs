//! Raw chunk reads: block/range geometry, EOF and zero-byte rules, hostile
//! member answers, replica fallback, concurrency boundary and cancellation.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod read_support;

use std::sync::Arc;

use read_support::*;
use s3drive_catalog::pool::{
    CHUNK_BLOCK_SIZE, ChunkEncoding as RowEncoding, PieceRole, PieceState,
};
use s3drive_chunk::ChunkError;
use s3drive_pool::MemberHealth;
use tokio_util::sync::CancellationToken;

fn err_of<T>(result: Result<T, ChunkError>) -> ChunkError {
    match result {
        Ok(_) => panic!("expected a typed error, got success"),
        Err(error) => error,
    }
}

fn raw_setup(
    seed: u64,
    content: &[u8],
) -> (s3drive_catalog::pool::ChunkRow, String, Arc<FakeStore>) {
    let chunk = chunk_row(seed, content, RowEncoding::Raw, 1);
    let key = raw_key(seed);
    let store = FakeStore::new();
    store.put_object(&key, content.to_vec());
    (chunk, key, store)
}

#[tokio::test]
async fn raw_ranges_hit_block_boundaries_and_eof_exactly() {
    let content = content(1, 2 * MIB + 12345);
    let (chunk, key, store) = raw_setup(1, &content);
    let pieces = vec![raw_piece(&chunk, &content, PieceRole::Primary, "p", &key)];
    let health = health_map(&[("p", MemberHealth::Healthy)]);
    let reader = reader(FakeMembers::new().with("p", store.clone()), 0, 2);
    let cancel = CancellationToken::new();
    let size = content.len() as u64;

    // whole chunk: three block GETs, last one shorter
    let all = reader
        .read_chunk(&chunk, &pieces, &health, None, cancel.clone())
        .await
        .unwrap();
    assert_eq!(all.as_ref(), content.as_slice());
    assert_eq!(store.calls(), 3);
    let log = store.log();
    assert_eq!(log[0], (key.clone(), 0, MIB as u64));
    assert_eq!(log[1], (key.clone(), MIB as u64, MIB as u64));
    assert_eq!(log[2], (key.clone(), 2 * MIB as u64, 12345));

    // one byte at the start
    store.reset_counts();
    let one = reader
        .read_range(&chunk, &pieces, &health, None, 0, 1, cancel.clone())
        .await
        .unwrap();
    assert_eq!(one.as_ref(), &content[..1]);
    assert_eq!(store.calls(), 1);

    // across the first block boundary
    store.reset_counts();
    let across = reader
        .read_range(
            &chunk,
            &pieces,
            &health,
            None,
            MIB as u64 - 1,
            2,
            cancel.clone(),
        )
        .await
        .unwrap();
    assert_eq!(across.as_ref(), &content[MIB - 1..MIB + 1]);
    assert_eq!(store.calls(), 2);

    // exactly one whole middle block
    store.reset_counts();
    let middle = reader
        .read_range(
            &chunk,
            &pieces,
            &health,
            None,
            MIB as u64,
            MIB as u64,
            cancel.clone(),
        )
        .await
        .unwrap();
    assert_eq!(middle.as_ref(), &content[MIB..2 * MIB]);
    assert_eq!(store.calls(), 1);

    // huge len clips at EOF (no overflow, no error)
    store.reset_counts();
    let tail = reader
        .read_range(
            &chunk,
            &pieces,
            &health,
            None,
            2 * MIB as u64,
            u64::MAX,
            cancel.clone(),
        )
        .await
        .unwrap();
    assert_eq!(tail.as_ref(), &content[2 * MIB..]);
    assert_eq!(store.calls(), 1);

    // zero length and offset at EOF are empty with no member call
    store.reset_counts();
    for (offset, len) in [(0, 0), (size, 0), (size, 5)] {
        let empty = reader
            .read_range(&chunk, &pieces, &health, None, offset, len, cancel.clone())
            .await
            .unwrap();
        assert!(empty.is_empty(), "offset {offset} len {len}");
    }
    assert_eq!(store.calls(), 0);

    // offset past the chunk is refused typed
    for offset in [size + 1, u64::MAX] {
        let error = err_of(
            reader
                .read_range(&chunk, &pieces, &health, None, offset, 1, cancel.clone())
                .await,
        );
        assert!(
            matches!(error, ChunkError::InvalidRange { offset: got, size: got_size, .. } if got == offset && got_size == size),
            "unexpected error: {error:?}"
        );
    }
    assert_eq!(store.calls(), 0);
}

#[tokio::test]
async fn a_zero_byte_chunk_is_empty_without_416_or_any_member_call() {
    let chunk = chunk_row(2, &[], RowEncoding::Raw, 1);
    let store = FakeStore::new();
    let health = health_map(&[("p", MemberHealth::Healthy)]);
    let reader = reader(FakeMembers::new().with("p", store.clone()), 0, 2);
    let cancel = CancellationToken::new();

    let whole = reader
        .read_chunk(&chunk, &[], &health, None, cancel.clone())
        .await
        .unwrap();
    assert!(whole.is_empty());
    let ranged = reader
        .read_range(&chunk, &[], &health, None, 0, 99, cancel.clone())
        .await
        .unwrap();
    assert!(ranged.is_empty());
    let error = err_of(
        reader
            .read_range(&chunk, &[], &health, None, 1, 0, cancel.clone())
            .await,
    );
    assert!(matches!(error, ChunkError::InvalidRange { size: 0, .. }));
    assert_eq!(store.calls(), 0);
}

#[tokio::test]
async fn raw_block_reads_reuse_the_verified_block_cache() {
    let content = content(3, MIB + 100);
    let (chunk, key, store) = raw_setup(3, &content);
    let pieces = vec![raw_piece(&chunk, &content, PieceRole::Primary, "p", &key)];
    let health = health_map(&[("p", MemberHealth::Healthy)]);
    let reader = reader(FakeMembers::new().with("p", store.clone()), 4 * MIB, 1);
    let cancel = CancellationToken::new();

    let first = reader
        .read_block(&chunk, &pieces, &health, None, 0, cancel.clone())
        .await
        .unwrap();
    assert_eq!(first.as_ref(), &content[..MIB]);
    assert_eq!(store.calls(), 1);

    let second = reader
        .read_block(&chunk, &pieces, &health, None, 0, cancel.clone())
        .await
        .unwrap();
    assert_eq!(second, first);
    assert_eq!(store.calls(), 1, "a cached block must not hit the member");

    let tail = reader
        .read_block(&chunk, &pieces, &health, None, 1, cancel.clone())
        .await
        .unwrap();
    assert_eq!(tail.as_ref(), &content[MIB..]);
    assert_eq!(store.calls(), 2);

    let stats = reader.cache_stats();
    assert_eq!(stats.hits, 1);
    assert_eq!(stats.misses, 2);
    assert_eq!(stats.entries, 2);
    assert_eq!(stats.bytes, content.len());
}

#[tokio::test]
async fn raw_bad_member_answers_are_typed_and_never_cached() {
    let content = content(4, MIB + 50);
    let health = health_map(&[("p", MemberHealth::Healthy)]);
    let cancel = CancellationToken::new();

    let cases: Vec<(&str, Fault)> = vec![
        ("short body", Fault::ShortBody(100)),
        ("long body", Fault::LongBody(11)),
        ("wrong total size", Fault::WrongTotal(1)),
        ("corrupt same length", Fault::Corrupt),
    ];
    for (name, fault) in cases {
        let chunk = chunk_row(40, &content, RowEncoding::Raw, 1);
        let key = raw_key(40);
        let store = FakeStore::new();
        store.put_object(&key, content.clone());
        store.set_fault(&key, fault);
        let pieces = vec![raw_piece(&chunk, &content, PieceRole::Primary, "p", &key)];
        let reader = reader(FakeMembers::new().with("p", store.clone()), 4 * MIB, 1);
        let error = err_of(
            reader
                .read_range(&chunk, &pieces, &health, None, 0, 64, cancel.clone())
                .await,
        );
        assert!(
            matches!(error, ChunkError::Integrity { .. }),
            "{name}: expected Integrity, got {error:?}"
        );
        assert_eq!(reader.cache_stats().entries, 0, "{name}: cached garbage");
        assert_eq!(store.calls(), 1, "{name}");
    }

    let transport_cases: Vec<(&str, Fault)> = vec![
        ("not found", Fault::NotFound),
        ("unavailable", Fault::Unavailable("connect timeout".into())),
        (
            "content-range mismatch",
            Fault::Provider("RangeHeaderMismatch".into(), "wrong span".into()),
        ),
        (
            "416",
            Fault::Provider("416".into(), "range not satisfiable".into()),
        ),
    ];
    for (name, fault) in transport_cases {
        let chunk = chunk_row(41, &content, RowEncoding::Raw, 1);
        let key = raw_key(41);
        let store = FakeStore::new();
        store.put_object(&key, content.clone());
        store.set_fault(&key, fault);
        let pieces = vec![raw_piece(&chunk, &content, PieceRole::Primary, "p", &key)];
        let reader = reader(FakeMembers::new().with("p", store.clone()), 4 * MIB, 1);
        let error = err_of(
            reader
                .read_range(&chunk, &pieces, &health, None, 0, 64, cancel.clone())
                .await,
        );
        assert!(
            matches!(error, ChunkError::Unavailable { .. }),
            "{name}: expected Unavailable, got {error:?}"
        );
        assert_eq!(reader.cache_stats().entries, 0, "{name}: cached garbage");
    }

    // a missing total_size is allowed, not an integrity failure
    let chunk = chunk_row(42, &content, RowEncoding::Raw, 1);
    let key = raw_key(42);
    let store = FakeStore::new();
    store.put_object(&key, content.clone());
    store.set_fault(&key, Fault::NoTotal);
    let pieces = vec![raw_piece(&chunk, &content, PieceRole::Primary, "p", &key)];
    let reader = reader(FakeMembers::new().with("p", store.clone()), 0, 1);
    let data = reader
        .read_range(&chunk, &pieces, &health, None, 0, 64, cancel.clone())
        .await
        .unwrap();
    assert_eq!(data.as_ref(), &content[..64]);
}

#[tokio::test]
async fn a_broken_or_missing_primary_falls_back_to_the_replica() {
    let content = content(5, 2 * MIB + 7);
    let health = health_map(&[("p", MemberHealth::Healthy), ("r", MemberHealth::Healthy)]);
    let cancel = CancellationToken::new();

    for (name, fault) in [
        ("corrupt", Some(Fault::Corrupt)),
        ("not found", Some(Fault::NotFound)),
        ("unavailable", Some(Fault::Unavailable("down".into()))),
        ("absent", None),
    ] {
        let chunk = chunk_row(50, &content, RowEncoding::Raw, 2);
        let key = raw_key(50);
        let primary = FakeStore::new();
        if let Some(fault) = fault {
            primary.put_object(&key, content.clone());
            primary.set_fault(&key, fault);
        }
        let replica = FakeStore::new();
        replica.put_object(&key, content.clone());
        let pieces = vec![
            raw_piece(&chunk, &content, PieceRole::Primary, "p", &key),
            raw_piece(&chunk, &content, PieceRole::Replica, "r", &key),
        ];
        let reader = reader(
            FakeMembers::new()
                .with("p", primary.clone())
                .with("r", replica.clone()),
            4 * MIB,
            2,
        );
        let data = reader
            .read_chunk(&chunk, &pieces, &health, None, cancel.clone())
            .await
            .unwrap();
        assert_eq!(data.as_ref(), content.as_slice(), "{name}");
        assert!(primary.calls() > 0, "{name}: primary was not tried first");
        assert_eq!(replica.calls(), 3, "{name}: replica should serve 3 blocks");
    }
}

#[tokio::test]
async fn when_every_copy_is_broken_the_read_fails_closed_as_integrity() {
    let content = content(6, MIB + 3);
    let chunk = chunk_row(60, &content, RowEncoding::Raw, 2);
    let key = raw_key(60);
    let primary = FakeStore::new();
    primary.put_object(&key, content.clone());
    primary.set_fault(&key, Fault::Corrupt);
    let replica = FakeStore::new();
    replica.put_object(&key, content.clone());
    replica.set_fault(&key, Fault::Corrupt);
    let pieces = vec![
        raw_piece(&chunk, &content, PieceRole::Primary, "p", &key),
        raw_piece(&chunk, &content, PieceRole::Replica, "r", &key),
    ];
    let health = health_map(&[("p", MemberHealth::Healthy), ("r", MemberHealth::Healthy)]);
    let reader = reader(
        FakeMembers::new()
            .with("p", primary.clone())
            .with("r", replica.clone()),
        4 * MIB,
        1,
    );
    let cancel = CancellationToken::new();
    let error = err_of(
        reader
            .read_block(&chunk, &pieces, &health, None, 0, cancel)
            .await,
    );
    assert!(matches!(error, ChunkError::Integrity { .. }));
    assert_eq!(primary.calls(), 1);
    assert_eq!(replica.calls(), 1);
    assert_eq!(reader.cache_stats().entries, 0);
}

#[tokio::test]
async fn an_offline_primary_loses_to_a_healthy_replica_without_being_called() {
    let content = content(7, MIB + 1);
    let chunk = chunk_row(70, &content, RowEncoding::Raw, 2);
    let key = raw_key(70);
    let primary = FakeStore::new();
    primary.put_object(&key, content.clone());
    let replica = FakeStore::new();
    replica.put_object(&key, content.clone());
    let pieces = vec![
        raw_piece(&chunk, &content, PieceRole::Primary, "p", &key),
        raw_piece(&chunk, &content, PieceRole::Replica, "r", &key),
    ];
    let health = health_map(&[("p", MemberHealth::Offline), ("r", MemberHealth::Healthy)]);
    let reader = reader(
        FakeMembers::new()
            .with("p", primary.clone())
            .with("r", replica.clone()),
        4 * MIB,
        1,
    );
    let data = reader
        .read_chunk(&chunk, &pieces, &health, None, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(data.as_ref(), content.as_slice());
    assert_eq!(primary.calls(), 0, "an offline primary should be last");
    assert_eq!(replica.calls(), 2);
}

#[tokio::test]
async fn empty_pieces_and_foreign_rows_are_typed_and_never_used() {
    let content = content(8, 64);
    let chunk = chunk_row(80, &content, RowEncoding::Raw, 1);
    let key = raw_key(80);
    let store = FakeStore::new();
    store.put_object(&key, content.clone());
    let health = health_map(&[("p", MemberHealth::Healthy)]);
    let reader = reader(FakeMembers::new().with("p", store.clone()), 0, 1);
    let cancel = CancellationToken::new();

    // no pieces at all
    let error = err_of(
        reader
            .read_range(&chunk, &[], &health, None, 0, 10, cancel.clone())
            .await,
    );
    assert!(matches!(
        error,
        ChunkError::Unrecoverable {
            available: 0,
            needed: 1,
            ..
        }
    ));

    // all rows say missing
    let missing = vec![piece_row(
        &chunk,
        0,
        PieceRole::Primary,
        "p",
        &key,
        raw_piece(&chunk, &content, PieceRole::Primary, "p", &key).checksum,
        PieceState::Missing,
    )];
    let error = err_of(
        reader
            .read_range(&chunk, &missing, &health, None, 0, 10, cancel.clone())
            .await,
    );
    assert!(matches!(error, ChunkError::Unrecoverable { .. }));

    // a row of another chunk and a shard row on a raw chunk are ignored
    let other = chunk_row(81, &content, RowEncoding::Raw, 1);
    let foreign = raw_piece(&other, &content, PieceRole::Primary, "p", &key);
    let wrong_role = piece_row(
        &chunk,
        3,
        PieceRole::Shard,
        "p",
        &key,
        raw_piece(&chunk, &content, PieceRole::Primary, "p", &key).checksum,
        PieceState::Present,
    );
    let error = err_of(
        reader
            .read_range(
                &chunk,
                &[foreign, wrong_role],
                &health,
                None,
                0,
                10,
                cancel.clone(),
            )
            .await,
    );
    assert!(matches!(error, ChunkError::Unrecoverable { .. }));
    assert_eq!(store.calls(), 0);
}

#[tokio::test]
async fn a_hostile_member_id_is_skipped_without_a_panic() {
    let content = content(9, 128);
    let (chunk, key, store) = raw_setup(90, &content);
    let good = raw_piece(&chunk, &content, PieceRole::Replica, "p", &key);
    let bad = piece_row(
        &chunk,
        0,
        PieceRole::Primary,
        "bad member id!",
        &key,
        good.checksum.clone(),
        PieceState::Present,
    );
    let health = health_map(&[("p", MemberHealth::Healthy)]);
    let reader = reader(FakeMembers::new().with("p", store.clone()), 0, 1);
    let data = reader
        .read_range(
            &chunk,
            &[bad, good],
            &health,
            None,
            0,
            32,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(data.as_ref(), &content[..32]);
}

#[tokio::test]
async fn a_corrupt_chunk_row_is_refused_before_any_member_call() {
    let content = content(10, 128);
    let key = raw_key(100);
    let store = FakeStore::new();
    store.put_object(&key, content.clone());
    let health = health_map(&[("p", MemberHealth::Healthy)]);
    let reader = reader(FakeMembers::new().with("p", store.clone()), 0, 1);
    let cancel = CancellationToken::new();
    let good = chunk_row(100, &content, RowEncoding::Raw, 1);
    let piece = raw_piece(&good, &content, PieceRole::Primary, "p", &key);

    let mut wrong_block_size = good.clone();
    wrong_block_size.block_size = CHUNK_BLOCK_SIZE / 2;
    let error = err_of(
        reader
            .read_range(
                &wrong_block_size,
                std::slice::from_ref(&piece),
                &health,
                None,
                0,
                1,
                cancel.clone(),
            )
            .await,
    );
    assert!(matches!(error, ChunkError::Integrity { .. }));

    let mut short_digests = good.clone();
    short_digests.block_digests.truncate(31);
    let error = err_of(
        reader
            .read_range(
                &short_digests,
                std::slice::from_ref(&piece),
                &health,
                None,
                0,
                1,
                cancel.clone(),
            )
            .await,
    );
    assert!(matches!(error, ChunkError::Integrity { .. }));

    let mut empty_chunk_with_digests = chunk_row(101, &[], RowEncoding::Raw, 1);
    empty_chunk_with_digests.block_digests = vec![0_u8; 32];
    let error = err_of(
        reader
            .read_range(
                &empty_chunk_with_digests,
                &[],
                &health,
                None,
                0,
                1,
                cancel.clone(),
            )
            .await,
    );
    assert!(matches!(error, ChunkError::Integrity { .. }));
    assert_eq!(store.calls(), 0);

    // a block index past the end is refused too
    let error = err_of(
        reader
            .read_block(&good, &[piece], &health, None, 1, cancel)
            .await,
    );
    assert!(matches!(error, ChunkError::Integrity { .. }));
    assert_eq!(store.calls(), 0);
}

#[tokio::test]
async fn multi_block_ranges_stay_within_read_concurrency() {
    let content = content(11, 4 * MIB);
    let (chunk, key, store) = raw_setup(110, &content);
    store.set_delay_ms(15);
    let pieces = vec![raw_piece(&chunk, &content, PieceRole::Primary, "p", &key)];
    let health = health_map(&[("p", MemberHealth::Healthy)]);
    let reader = reader(FakeMembers::new().with("p", store.clone()), 0, 2);
    let data = reader
        .read_range(
            &chunk,
            &pieces,
            &health,
            None,
            0,
            4 * MIB as u64,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(data.as_ref(), content.as_slice());
    assert_eq!(store.calls(), 4);
    let peak = store.max_in_flight();
    assert!(peak <= 2, "concurrency bound exceeded: peak {peak}");
    assert!(peak >= 2, "blocks did not overlap at all: peak {peak}");
}

#[tokio::test]
async fn a_cancelled_token_stops_before_and_during_a_fetch() {
    let content = content(12, MIB + 10);
    let (chunk, key, store) = raw_setup(120, &content);
    store.set_delay_ms(80);
    let pieces = vec![raw_piece(&chunk, &content, PieceRole::Primary, "p", &key)];
    let health = health_map(&[("p", MemberHealth::Healthy)]);
    let reader = reader(FakeMembers::new().with("p", store.clone()), 0, 1);

    let cancelled = CancellationToken::new();
    cancelled.cancel();
    let error = err_of(
        reader
            .read_range(&chunk, &pieces, &health, None, 0, 10, cancelled)
            .await,
    );
    assert!(matches!(error, ChunkError::Cancelled));
    assert_eq!(store.calls(), 0);

    let token = CancellationToken::new();
    let trigger = token.clone();
    let read = reader.read_range(&chunk, &pieces, &health, None, 0, 10, token.clone());
    tokio::pin!(read);
    tokio::select! {
        result = &mut read => panic!("read finished too early: {result:?}"),
        () = async move {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            trigger.cancel();
        } => {}
    }
    let error = err_of(read.await);
    assert!(matches!(error, ChunkError::Cancelled), "got {error:?}");
}

#[tokio::test]
async fn chunk_range_helper_intersects_a_file_range_with_one_chunk() {
    use s3drive_chunk::chunk_range;
    // chunk at 16 MiB, 16 MiB long: range inside, crossing start, crossing end
    let start = 16 * MIB as u64;
    let len = 16 * MIB as u32;
    assert_eq!(chunk_range(start, len, start, start + 10), Some((0, 10)));
    assert_eq!(chunk_range(start, len, start - 5, start + 5), Some((0, 5)));
    assert_eq!(
        chunk_range(start, len, start + len as u64 - 3, start + len as u64 + 100),
        Some((len as u64 - 3, 3))
    );
    assert_eq!(chunk_range(start, len, 0, start), None);
    assert_eq!(
        chunk_range(start, len, start + len as u64, start + len as u64 + 1),
        None
    );
    assert_eq!(chunk_range(start, len, 10, 10), None);
    assert_eq!(chunk_range(u64::MAX, 10, 0, 10), None);
}
