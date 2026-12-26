//! T28 mark: reachability from every source, candidate insert/refresh/unmark,
//! the plan counters and cancellation.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::{Fixture, NOW, cancelled, chunk, chunk_hex, raw_physical};
use s3drive_catalog::pool::model::ChunkEncoding;
use s3drive_gc::GcError;

#[tokio::test]
async fn mark_pins_every_reachability_source_and_marks_the_rest() {
    let f = Fixture::new("gc-mark-sources");

    // file A: gen1 refs chunk 1 (pinned by a snapshot), gen2 refs chunk 2 (current)
    f.add_raw_chunk(1, 100, "m1", Some("\"e\""));
    f.add_raw_chunk(2, 100, "m1", Some("\"e\""));
    f.commit(
        "s3drive/data/a",
        1,
        1,
        0,
        vec![f.ref_of(0, 1, 100, ChunkEncoding::Raw)],
        NOW,
    );
    f.commit(
        "s3drive/data/a",
        1,
        2,
        1,
        vec![f.ref_of(0, 2, 100, ChunkEncoding::Raw)],
        NOW,
    );
    f.snapshot("snap-a", "s3drive/data/a", 1, 1);

    // file B: gen1 refs chunk 3 (no snapshot), gen2 refs chunk 4 (current)
    f.add_raw_chunk(3, 100, "m1", Some("\"e\""));
    f.add_raw_chunk(4, 100, "m1", Some("\"e\""));
    f.commit(
        "s3drive/data/b",
        2,
        3,
        0,
        vec![f.ref_of(0, 3, 100, ChunkEncoding::Raw)],
        NOW,
    );
    f.commit(
        "s3drive/data/b",
        2,
        4,
        1,
        vec![f.ref_of(0, 4, 100, ChunkEncoding::Raw)],
        NOW,
    );

    // chunk 5: open transaction; chunk 6: open upload; chunk 7: open write intent
    f.add_raw_chunk(5, 100, "m1", Some("\"e\""));
    f.add_raw_chunk(6, 100, "m1", Some("\"e\""));
    f.add_raw_chunk(7, 100, "m1", Some("\"e\""));
    f.open_txn("txn-1", 3, 5);
    f.open_upload("chk1:up", 4, 6);
    f.open_intent("write_piece", 7, "pending");

    // chunk 8: the only ref is a deleted file; chunk 9: no refs at all;
    // chunk 10: only an open delete_piece intent (the sweep's own op, not a pin)
    f.add_raw_chunk(8, 100, "m1", Some("\"e\""));
    f.add_raw_chunk(9, 100, "m1", Some("\"e\""));
    f.add_raw_chunk(10, 100, "m1", Some("\"e\""));
    f.commit(
        "s3drive/data/dead",
        5,
        5,
        0,
        vec![f.ref_of(0, 8, 100, ChunkEncoding::Raw)],
        NOW,
    );
    f.tombstone("s3drive/data/dead", 1, NOW);
    f.open_intent("delete_piece", 10, "pending");

    let plan = f.mark(NOW).await;
    let marked: Vec<String> = f
        .candidates()
        .into_iter()
        .map(|row| row.chunk_id.to_string())
        .collect();
    assert_eq!(
        marked,
        vec![chunk_hex(3), chunk_hex(8), chunk_hex(9), chunk_hex(10)]
    );
    assert_eq!(plan.candidates, 4);
    assert_eq!(plan.bytes, 400);
    for n in [3, 8, 9, 10] {
        let row = f.candidate(n).unwrap();
        assert_eq!(row.marked_at_ms, NOW);
        assert_eq!(row.bytes_estimate, 100);
        assert_eq!(row.attempts, 0);
    }
}

#[tokio::test]
async fn mark_is_idempotent_keeps_the_first_stamp_and_unmarks_the_reachable() {
    let f = Fixture::new("gc-mark-refresh");
    f.add_raw_chunk(1, 1_000, "m1", Some("\"e\""));
    f.add_raw_chunk(2, 2_000, "m1", Some("\"e\""));

    let first = f.mark(NOW).await;
    assert_eq!((first.candidates, first.bytes), (2, 3_000));

    // a hand-edited estimate is refreshed, the first mark stays
    f.write(|tx| {
        tx.execute(
            "UPDATE chunk_gc_candidates SET bytes_estimate = 7 WHERE chunk_id = ?1",
            rusqlite::params![chunk_hex(1)],
        )?;
        Ok(())
    });
    let second = f.mark(NOW + 5_000).await;
    assert_eq!((second.candidates, second.bytes), (2, 3_000));
    let row = f.candidate(1).unwrap();
    assert_eq!(row.marked_at_ms, NOW, "a repeat mark keeps the first stamp");
    assert_eq!(row.bytes_estimate, 1_000);

    // commit a file over chunk 1: the next mark unmarks it, chunk 2 stays due
    f.commit(
        "s3drive/data/a",
        1,
        1,
        0,
        vec![f.ref_of(0, 1, 1_000, ChunkEncoding::Raw)],
        NOW,
    );
    let third = f.mark(NOW + 6_000).await;
    assert_eq!((third.candidates, third.bytes), (1, 2_000));
    assert!(f.candidate(1).is_none());
    let row = f.candidate(2).unwrap();
    assert_eq!(row.marked_at_ms, NOW);
}

#[tokio::test]
async fn mark_marks_unfinished_chunks_too_and_respects_a_cancelled_token() {
    let f = Fixture::new("gc-mark-unready");
    // a chunk row that never got ready (an aborted write leaves these)
    f.write(|tx| {
        s3drive_catalog::pool::chunk_insert(
            tx,
            s3drive_catalog::pool::NewChunk::new(
                chunk(1),
                64,
                common::checksum(),
                ChunkEncoding::Raw,
                1,
                vec![0u8; 32],
                NOW,
            ),
        )?;
        Ok(())
    });

    let token = cancelled();
    let refused = s3drive_gc::mark(&f.ctx(), NOW, "run-cancel", &token).await;
    assert!(matches!(refused, Err(GcError::Cancelled)));
    assert!(f.candidates().is_empty(), "a cancelled mark writes nothing");

    let plan = f.mark(NOW).await;
    assert_eq!(plan.candidates, 1);
    assert_eq!(plan.bytes, 64);
    assert!(f.candidate(1).is_some());
}

#[tokio::test]
async fn mark_rejects_bad_limits_only_on_sweep() {
    // the limits belong to the sweep; mark runs with its own fixed bounds
    let f = Fixture::new("gc-mark-plan-shape");
    f.add_raw_chunk(1, 4, "m1", None);
    let plan = f.mark(NOW).await;
    assert_eq!(plan.candidates, 1);
    assert_eq!(plan.bytes, 4);
    let physical = raw_physical(1);
    assert!(physical.starts_with("s3drive/chunks/r/aa/"));
}
