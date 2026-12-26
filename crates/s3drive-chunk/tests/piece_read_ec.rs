//! EC 4+2 reads: direct data-shard GET, short-chunk slice mapping, fallback
//! reconstruction from four verified shards, corrupt-shard exclusion, quorum
//! refusals and cache reuse.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod read_support;

use read_support::*;
use s3drive_catalog::pool::{PieceRole, PieceRow, PieceState};
use s3drive_chunk::{ChunkError, PieceReader};
use tokio_util::sync::CancellationToken;

fn err_of<T>(result: Result<T, ChunkError>) -> ChunkError {
    match result {
        Ok(_) => panic!("expected a typed error, got success"),
        Err(error) => error,
    }
}

fn ec_reader(ec: &EcChunk, cache_bytes: usize, concurrency: usize) -> PieceReader {
    let mut members = FakeMembers::new();
    for (name, store) in ec.members.iter().zip(ec.stores.iter()) {
        members = members.with(name, store.clone());
    }
    reader(members, cache_bytes, concurrency)
}

fn without(ec: &EcChunk, lost: &[u8]) -> Vec<PieceRow> {
    ec.pieces
        .iter()
        .filter(|piece| !lost.contains(&piece.piece_index))
        .cloned()
        .collect()
}

#[tokio::test]
async fn ec_healthy_block_reads_one_data_shard_with_one_get() {
    let data = content(1, 4 * MIB);
    let ec = ec_chunk(200, &data);
    let health = health_all(&ec.members);
    let pieces = ec.pieces.clone();
    let cancel = CancellationToken::new();

    // range inside block 2 (data shard 2): one GET, to that member only
    let reader = ec_reader(&ec, 0, 2);
    let slice = reader
        .read_range(
            &ec.row,
            &pieces,
            &health,
            None,
            2 * MIB as u64 + 10,
            100,
            cancel.clone(),
        )
        .await
        .unwrap();
    assert_eq!(slice.as_ref(), &data[2 * MIB + 10..2 * MIB + 110]);
    for (index, store) in ec.stores.iter().enumerate() {
        let expected = u64::from(index == 2);
        assert_eq!(store.calls(), expected, "store m{index}");
    }
    let log = ec.stores[2].log();
    assert_eq!(log.len(), 1);
    assert_eq!(log[0].0, ec.keys[2]);
    assert_eq!(log[0].1, 0, "block 2 starts at shard 2 offset 0");
    assert_eq!(log[0].2, MIB as u64);

    // whole chunk: one GET per data shard, parity untouched
    for store in &ec.stores {
        store.reset_counts();
    }
    let reader = ec_reader(&ec, 0, 2);
    let whole = reader
        .read_chunk(&ec.row, &pieces, &health, None, cancel.clone())
        .await
        .unwrap();
    assert_eq!(whole.as_ref(), data.as_slice());
    for (index, store) in ec.stores.iter().enumerate() {
        let expected = u64::from(index < 4);
        assert_eq!(store.calls(), expected, "whole chunk store m{index}");
    }
}

#[tokio::test]
async fn ec_cached_block_hits_without_a_second_member_call() {
    let data = content(2, 4 * MIB);
    let ec = ec_chunk(201, &data);
    let health = health_all(&ec.members);
    let pieces = ec.pieces.clone();
    let reader = ec_reader(&ec, 4 * MIB, 1);
    let cancel = CancellationToken::new();

    let first = reader
        .read_block(&ec.row, &pieces, &health, None, 1, cancel.clone())
        .await
        .unwrap();
    assert_eq!(first.as_ref(), &data[MIB..2 * MIB]);
    assert_eq!(ec.stores[1].calls(), 1);
    let second = reader
        .read_block(&ec.row, &pieces, &health, None, 1, cancel.clone())
        .await
        .unwrap();
    assert_eq!(second, first);
    assert_eq!(ec.stores[1].calls(), 1, "a cached block must not refetch");
    let stats = reader.cache_stats();
    assert_eq!(stats.hits, 1);
    assert_eq!(stats.misses, 1);
    assert_eq!(stats.entries, 1);
}

#[tokio::test]
async fn ec_short_chunk_block_spanning_two_data_shards_assembles_from_both() {
    let data = content(3, 2 * MIB + 500_000);
    let ec = ec_chunk(202, &data);
    let health = health_all(&ec.members);
    let pieces = ec.pieces.clone();
    let reader = ec_reader(&ec, 0, 1);

    // this short chunk's shard size is below 1 MiB, so block 0 straddles data
    // shards 0 and 1
    let block = reader
        .read_range(
            &ec.row,
            &pieces,
            &health,
            None,
            0,
            MIB as u64,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(block.as_ref(), &data[..MIB]);
    for (index, store) in ec.stores.iter().enumerate() {
        let expected = u64::from(index == 0 || index == 1);
        assert_eq!(store.calls(), expected, "store m{index}");
    }
    let log0 = ec.stores[0].log();
    let log1 = ec.stores[1].log();
    assert_eq!(log0.len(), 1);
    assert_eq!(log1.len(), 1);
    assert_eq!(log0[0].2 + log1[0].2, MIB as u64);
}

#[tokio::test]
async fn ec_reconstructs_when_one_or_two_shards_are_lost() {
    let data = content(4, 4 * MIB);
    let cases: [(&[u8], usize); 4] = [(&[0], 0), (&[1], 1), (&[0, 1], 0), (&[2, 3], 2)];
    for (case, (lost, block)) in cases.into_iter().enumerate() {
        let ec = ec_chunk(210 + case as u64, &data);
        let health = health_all(&ec.members);
        let pieces = without(&ec, lost);
        let reader = ec_reader(&ec, 0, 1);
        let expected = &data[block * MIB..(block + 1) * MIB];
        let got = reader
            .read_block(
                &ec.row,
                &pieces,
                &health,
                None,
                block,
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(got.as_ref(), expected, "lost {lost:?}");
        // lost shards were not touched at all (no rows)
        for &index in lost {
            assert_eq!(
                ec.stores[usize::from(index)].calls(),
                0,
                "lost shard {index} called"
            );
        }
    }
}

#[tokio::test]
async fn ec_lost_data_shard_reconstructs_the_whole_chunk_read() {
    let data = content(5, 4 * MIB);
    let ec = ec_chunk(220, &data);
    let health = health_all(&ec.members);
    let pieces = without(&ec, &[0]);
    let reader = ec_reader(&ec, 4 * MIB, 2);
    let got = reader
        .read_chunk(&ec.row, &pieces, &health, None, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(got.as_ref(), data.as_slice());
    assert_eq!(ec.stores[0].calls(), 0);
}

#[tokio::test]
async fn ec_reconstructs_a_short_chunk_block_whose_shard_is_lost() {
    let data = content(6, 2 * MIB + 500_000);
    let ec = ec_chunk(221, &data);
    let health = health_all(&ec.members);
    let pieces = without(&ec, &[1]);
    let reader = ec_reader(&ec, 0, 1);
    let got = reader
        .read_block(&ec.row, &pieces, &health, None, 1, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(got.as_ref(), &data[MIB..2 * MIB]);
}

#[tokio::test]
async fn ec_with_fewer_than_four_live_shards_is_unrecoverable() {
    let data = content(7, 4 * MIB);
    let ec = ec_chunk(230, &data);
    let health = health_all(&ec.members);
    let reader = ec_reader(&ec, 4 * MIB, 1);
    let cancel = CancellationToken::new();

    // only shards 3, 4, 5 remain; block 0 needs shard 0
    let pieces = without(&ec, &[0, 1, 2]);
    let error = err_of(
        reader
            .read_block(&ec.row, &pieces, &health, None, 0, cancel.clone())
            .await,
    );
    assert!(
        matches!(
            error,
            ChunkError::Unrecoverable {
                available: 3,
                needed: 4,
                ..
            }
        ),
        "unexpected error: {error:?}"
    );
    assert_eq!(reader.cache_stats().entries, 0);

    // no piece rows at all
    let error = err_of(
        reader
            .read_block(&ec.row, &[], &health, None, 0, cancel)
            .await,
    );
    assert!(matches!(
        error,
        ChunkError::Unrecoverable {
            available: 0,
            needed: 4,
            ..
        }
    ));
    let _ = ec.stores.iter().map(|store| store.calls()).sum::<u64>();
}

#[tokio::test]
async fn ec_a_corrupt_shard_is_never_fed_to_the_decoder() {
    let data = content(8, 4 * MIB);
    let health_entries = [
        ("m0", s3drive_pool::MemberHealth::Healthy),
        ("m1", s3drive_pool::MemberHealth::Healthy),
        ("m2", s3drive_pool::MemberHealth::Healthy),
        ("m3", s3drive_pool::MemberHealth::Healthy),
        ("m4", s3drive_pool::MemberHealth::Healthy),
        ("m5", s3drive_pool::MemberHealth::Healthy),
    ];
    let health = health_map(&health_entries);
    let cancel = CancellationToken::new();

    // corrupt data shard 0: direct block fails, reconstruct skips it and uses
    // shards 1, 2, 3, 4
    let ec = ec_chunk(240, &data);
    ec.stores[0].set_fault(&ec.keys[0], Fault::Corrupt);
    let reader = ec_reader(&ec, 0, 1);
    let got = reader
        .read_block(&ec.row, &ec.pieces, &health, None, 0, cancel.clone())
        .await
        .unwrap();
    assert_eq!(got.as_ref(), &data[..MIB]);
    assert_eq!(ec.stores[0].calls(), 2, "direct + checksum-rejected");
    for store in &ec.stores[1..=4] {
        assert_eq!(store.calls(), 1);
    }
    assert_eq!(ec.stores[5].calls(), 0);

    // corrupt shard 0 + unavailable shard 1: still four good shards 2,3,4,5
    let ec = ec_chunk(241, &data);
    ec.stores[0].set_fault(&ec.keys[0], Fault::Corrupt);
    ec.stores[1].set_fault(&ec.keys[1], Fault::NotFound);
    let reader = ec_reader(&ec, 0, 1);
    let got = reader
        .read_block(&ec.row, &ec.pieces, &health, None, 0, cancel.clone())
        .await
        .unwrap();
    assert_eq!(got.as_ref(), &data[..MIB]);
    assert_eq!(ec.stores[0].calls(), 2);
    assert_eq!(ec.stores[1].calls(), 1);
    for store in &ec.stores[2..=4] {
        assert_eq!(store.calls(), 1);
    }
    assert_eq!(ec.stores[5].calls(), 1);

    // a corrupt shard not on the direct path is never touched
    let ec = ec_chunk(242, &data);
    ec.stores[3].set_fault(&ec.keys[3], Fault::Corrupt);
    let reader = ec_reader(&ec, 0, 1);
    let got = reader
        .read_block(&ec.row, &ec.pieces, &health, None, 0, cancel)
        .await
        .unwrap();
    assert_eq!(got.as_ref(), &data[..MIB]);
    assert_eq!(ec.stores[3].calls(), 0);
}

#[tokio::test]
async fn ec_corrupt_shards_without_a_quorum_fail_closed_as_integrity() {
    let data = content(9, 4 * MIB);
    let health = health_all(&["m0", "m1", "m2", "m3", "m4", "m5"]);
    let cancel = CancellationToken::new();

    // four live shards, one corrupt: only three verified
    let ec = ec_chunk(250, &data);
    ec.stores[0].set_fault(&ec.keys[0], Fault::Corrupt);
    let pieces = without(&ec, &[1, 5]);
    let reader = ec_reader(&ec, 4 * MIB, 1);
    let error = err_of(
        reader
            .read_block(&ec.row, &pieces, &health, None, 0, cancel.clone())
            .await,
    );
    assert!(
        matches!(error, ChunkError::Integrity { .. }),
        "unexpected error: {error:?}"
    );
    assert_eq!(reader.cache_stats().entries, 0);

    // all six rows present, three shards corrupt: still cannot reach four
    let ec = ec_chunk(251, &data);
    ec.stores[0].set_fault(&ec.keys[0], Fault::Corrupt);
    ec.stores[1].set_fault(&ec.keys[1], Fault::Corrupt);
    ec.stores[2].set_fault(&ec.keys[2], Fault::Corrupt);
    let reader = ec_reader(&ec, 4 * MIB, 1);
    let error = err_of(
        reader
            .read_block(&ec.row, &ec.pieces, &health, None, 0, cancel)
            .await,
    );
    assert!(
        matches!(error, ChunkError::Integrity { .. }),
        "unexpected error: {error:?}"
    );
    assert_eq!(reader.cache_stats().entries, 0);
}

#[tokio::test]
async fn ec_bad_length_or_transport_failures_fall_back_to_reconstruction() {
    let data = content(10, 4 * MIB);
    let health = health_all(&["m0", "m1", "m2", "m3", "m4", "m5"]);
    let cancel = CancellationToken::new();

    for (case, fault) in [
        (0, Fault::ShortBody(10)),
        (1, Fault::LongBody(1)),
        (2, Fault::NotFound),
        (3, Fault::Unavailable("offline".into())),
        (
            4,
            Fault::Provider("RangeHeaderMismatch".into(), "bad".into()),
        ),
        (5, Fault::WrongTotal(7)),
    ] {
        let ec = ec_chunk(260 + case, &data);
        ec.stores[0].set_fault(&ec.keys[0], fault);
        let reader = ec_reader(&ec, 0, 1);
        let got = reader
            .read_block(&ec.row, &ec.pieces, &health, None, 0, cancel.clone())
            .await
            .unwrap();
        assert_eq!(got.as_ref(), &data[..MIB], "case {case}");
        assert_eq!(ec.stores[0].calls(), 2, "case {case}: direct + reconstruct");
    }

    // every shard answers 404: rows exist >= quorum, nothing corrupt -> Unavailable
    let ec = ec_chunk(270, &data);
    for shard in 0..6 {
        ec.stores[shard].set_fault(&ec.keys[shard], Fault::NotFound);
    }
    let reader = ec_reader(&ec, 0, 1);
    let error = err_of(
        reader
            .read_block(&ec.row, &ec.pieces, &health, None, 0, cancel)
            .await,
    );
    assert!(
        matches!(error, ChunkError::Unavailable { .. }),
        "unexpected error: {error:?}"
    );
}

#[tokio::test]
async fn ec_direct_tries_the_next_copy_of_a_data_shard_before_reconstructing() {
    use s3drive_pool::MemberHealth;

    let data = content(13, 4 * MIB);
    let ec = ec_chunk(300, &data);
    let extra = FakeStore::new();
    extra.put_object(&ec.keys[0], ec.shards[0].clone());
    // shard 0 is also on m7, and its primary copy m0 lies
    ec.stores[0].set_fault(&ec.keys[0], Fault::Corrupt);
    let mut pieces = ec.pieces.clone();
    pieces.push(piece_row(
        &ec.row,
        0,
        PieceRole::Shard,
        "m7",
        &ec.keys[0],
        ec.pieces[0].checksum.clone(),
        PieceState::Present,
    ));
    let mut members = FakeMembers::new();
    for (name, store) in ec.members.iter().zip(ec.stores.iter()) {
        members = members.with(name, store.clone());
    }
    members = members.with("m7", extra.clone());
    let reader = reader(members, 0, 1);
    let mut health = health_all(&ec.members);
    health.set(
        &s3drive_pool::MemberId::new("m7").unwrap(),
        MemberHealth::Healthy,
    );

    let got = reader
        .read_block(&ec.row, &pieces, &health, None, 0, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(got.as_ref(), &data[..MIB]);
    assert_eq!(ec.stores[0].calls(), 1, "corrupt copy tried and rejected");
    assert_eq!(extra.calls(), 1, "second copy of the same shard used");
    for store in &ec.stores[1..] {
        assert_eq!(store.calls(), 0, "no reconstruct needed");
    }
}

#[tokio::test]
async fn ec_foreign_or_hostile_rows_are_ignored_and_cancel_holds() {
    let data = content(11, 4 * MIB);
    let ec = ec_chunk(280, &data);
    let health = health_all(&ec.members);
    let cancel = CancellationToken::new();

    // foreign chunk row, out-of-range shard index and an unparseable member
    let other = chunk_row(281, &data, s3drive_catalog::pool::ChunkEncoding::Ec42, 1);
    let foreign = piece_row(
        &other,
        2,
        PieceRole::Shard,
        "m0",
        &ec.keys[2],
        ec.pieces[0].checksum.clone(),
        PieceState::Present,
    );
    let bad_index = piece_row(
        &ec.row,
        9,
        PieceRole::Shard,
        "m5",
        &ec.keys[5],
        ec.pieces[5].checksum.clone(),
        PieceState::Present,
    );
    let bad_member = piece_row(
        &ec.row,
        2,
        PieceRole::Shard,
        "bad member!",
        &ec.keys[2],
        ec.pieces[2].checksum.clone(),
        PieceState::Present,
    );
    let mut pieces = ec.pieces.clone();
    pieces.push(foreign);
    pieces.push(bad_index);
    pieces.push(bad_member);
    let reader = ec_reader(&ec, 0, 1);
    let got = reader
        .read_block(&ec.row, &pieces, &health, None, 2, cancel.clone())
        .await
        .unwrap();
    assert_eq!(got.as_ref(), &data[2 * MIB..3 * MIB]);

    let cancelled = CancellationToken::new();
    cancelled.cancel();
    let error = err_of(
        reader
            .read_block(&ec.row, &pieces, &health, None, 2, cancelled)
            .await,
    );
    assert!(matches!(error, ChunkError::Cancelled));
}

#[tokio::test]
async fn ec_a_reconstructed_block_is_cached_after_content_verification() {
    let data = content(12, 4 * MIB);
    let ec = ec_chunk(290, &data);
    let health = health_all(&ec.members);
    let pieces = without(&ec, &[0]);
    let reader = ec_reader(&ec, 4 * MIB, 1);
    let cancel = CancellationToken::new();

    let first = reader
        .read_block(&ec.row, &pieces, &health, None, 0, cancel.clone())
        .await
        .unwrap();
    assert_eq!(first.as_ref(), &data[..MIB]);
    let calls_after_first: Vec<u64> = ec.stores.iter().map(|store| store.calls()).collect();
    assert_eq!(calls_after_first[0], 0);
    assert!(calls_after_first[1..5].iter().all(|&calls| calls == 1));
    assert_eq!(reader.cache_stats().entries, 1);

    let second = reader
        .read_block(&ec.row, &pieces, &health, None, 0, cancel)
        .await
        .unwrap();
    assert_eq!(second, first);
    let calls_after_second: Vec<u64> = ec.stores.iter().map(|store| store.calls()).collect();
    assert_eq!(calls_after_second, calls_after_first);
    assert_eq!(reader.cache_stats().hits, 1);
}
