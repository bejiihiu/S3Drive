//! GC reclaims chunks that stopped being reachable when a file was overwritten
//! or tombstoned: the old generation's `chunk_refs` rows must not pin the chunk
//! or block deleting its `chunks` row through the foreign key.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::{Fixture, NOW, chunk, ec_physical};
use s3drive_catalog::pool::model::{ChunkEncoding, FileState};
use s3drive_gc::PieceDeleteOutcome;

const GRACE: u64 = 1_000;

fn deferred_unavailable() -> PieceDeleteOutcome {
    PieceDeleteOutcome::Deferred(s3drive_gc::DeferReason::Unavailable("offline".to_owned()))
}

#[tokio::test]
async fn sweep_deletes_an_overwritten_files_old_chunk_and_prunes_its_refs() {
    let f = Fixture::new("gc-reclaim-overwrite");
    f.add_raw_chunk(1, 1_000, "m1", Some("\"e1\""));
    f.add_raw_chunk(2, 2_000, "m1", Some("\"e2\""));
    f.commit(
        "s3drive/data/a",
        1,
        1,
        0,
        vec![f.ref_of(0, 1, 1_000, ChunkEncoding::Raw)],
        NOW,
    );
    f.commit(
        "s3drive/data/a",
        1,
        2,
        1,
        vec![f.ref_of(0, 2, 2_000, ChunkEncoding::Raw)],
        NOW + 10,
    );
    assert_eq!(f.indexed_used("m1"), 3_000);

    let plan = f.mark(NOW + 100).await;
    assert_eq!(
        plan.candidates, 1,
        "only the old generation's chunk is dead"
    );
    assert!(f.candidate(1).is_some());
    assert!(f.candidate(2).is_none());

    let report = f.sweep(NOW + GRACE + 100, GRACE).await;
    assert_eq!(report.swept_chunks, 1);
    assert_eq!(report.swept_pieces, 1);
    assert_eq!(report.bytes_freed, 1_000);
    assert_eq!(report.deferred, 0);

    // the old chunk and its piece are gone; the current generation is intact
    assert!(!f.chunk_exists(1));
    assert_eq!(f.piece_count(1), 0);
    assert!(f.chunk_exists(2));
    assert_eq!(f.piece_count(2), 1);
    assert_eq!(
        f.indexed_used("m1"),
        2_000,
        "ledger drops only the swept piece"
    );

    // the generation row stays for history and snapshot FKs, its dead ref is gone
    assert!(f.generation_row("s3drive/data/a", 1).is_some());
    assert!(
        f.refs_of("s3drive/data/a", 1).is_empty(),
        "the dead generation no longer holds the swept chunk"
    );
    let live_refs = f.refs_of("s3drive/data/a", 2);
    assert_eq!(live_refs.len(), 1);
    assert_eq!(live_refs[0].chunk_id, chunk(2));
    let file = f.file_row("s3drive/data/a").unwrap();
    assert_eq!(file.state, FileState::Live);
    assert_eq!(file.generation, 2);

    // a second sweep changes nothing and calls no deleter
    let seq = f.catalog.lock().unwrap().seq().unwrap();
    let again = f.sweep(NOW + 3 * GRACE, GRACE).await;
    assert_eq!(again.swept_chunks, 0);
    assert_eq!(again.deferred, 0);
    assert_eq!(f.deleter.calls().len(), 1);
    assert_eq!(f.catalog.lock().unwrap().seq().unwrap(), seq);
}

#[tokio::test]
async fn sweep_prunes_only_the_dead_refs_of_a_shared_old_generation() {
    let f = Fixture::new("gc-reclaim-shared");
    // gen1: [1, 2]; gen2: [2]: chunk 2 is reused, chunk 1 is dead
    for n in 1..=2 {
        f.add_raw_chunk(n, 100, "m1", Some("\"e\""));
    }
    f.commit(
        "s3drive/data/a",
        1,
        1,
        0,
        vec![
            f.ref_of(0, 1, 100, ChunkEncoding::Raw),
            f.ref_of(1, 2, 100, ChunkEncoding::Raw),
        ],
        NOW,
    );
    f.commit(
        "s3drive/data/a",
        1,
        2,
        1,
        vec![f.ref_of(0, 2, 100, ChunkEncoding::Raw)],
        NOW + 10,
    );

    let plan = f.mark(NOW + 100).await;
    assert_eq!(plan.candidates, 1);

    let report = f.sweep(NOW + GRACE + 100, GRACE).await;
    assert_eq!(report.swept_chunks, 1);
    assert_eq!(report.bytes_freed, 100);

    // gen1 keeps only its still-reachable chunk 2 (at its original index 1)
    let old = f.refs_of("s3drive/data/a", 1);
    assert_eq!(old.len(), 1);
    assert_eq!(old[0].chunk_id, chunk(2));
    assert_eq!(old[0].chunk_index, 1);
    let current = f.refs_of("s3drive/data/a", 2);
    assert_eq!(current.len(), 1);
    assert_eq!(current[0].chunk_id, chunk(2));
    assert!(f.chunk_exists(2));
    assert!(!f.chunk_exists(1));
    assert_eq!(f.indexed_used("m1"), 100);
}

#[tokio::test]
async fn sweep_collects_a_tombstoned_files_chunks_and_keeps_the_tombstone() {
    let f = Fixture::new("gc-reclaim-tombstone");
    f.add_raw_chunk(1, 1_000, "m1", Some("\"e1\""));
    f.commit(
        "s3drive/data/dead",
        1,
        1,
        0,
        vec![f.ref_of(0, 1, 1_000, ChunkEncoding::Raw)],
        NOW,
    );
    f.tombstone("s3drive/data/dead", 1, NOW + 10);
    let sha_before = f.file_row("s3drive/data/dead").unwrap().manifest_sha256;

    let plan = f.mark(NOW + 100).await;
    assert_eq!(plan.candidates, 1);

    let report = f.sweep(NOW + GRACE + 100, GRACE).await;
    assert_eq!(report.swept_chunks, 1);
    assert_eq!(report.swept_pieces, 1);
    assert_eq!(report.bytes_freed, 1_000);
    assert_eq!(report.deferred, 0);

    assert!(!f.chunk_exists(1));
    assert_eq!(f.piece_count(1), 0);
    assert_eq!(f.indexed_used("m1"), 0);
    assert!(f.refs_of("s3drive/data/dead", 1).is_empty());
    // the file row tombstone and its generation row survive the GC
    let file = f.file_row("s3drive/data/dead").unwrap();
    assert_eq!(file.state, FileState::Deleted);
    assert_eq!(file.generation, 2);
    assert_eq!(file.manifest_sha256, sha_before);
    assert!(f.generation_row("s3drive/data/dead", 1).is_some());

    let again = f.sweep(NOW + 3 * GRACE, GRACE).await;
    assert_eq!(again, Default::default());
    assert_eq!(f.deleter.calls().len(), 1);
}

#[tokio::test]
async fn sweep_keeps_a_chunk_pinned_by_an_active_snapshot_and_its_refs() {
    let f = Fixture::new("gc-reclaim-snapshot");
    f.add_raw_chunk(1, 1_000, "m1", Some("\"e1\""));
    f.add_raw_chunk(2, 2_000, "m1", Some("\"e2\""));
    f.commit(
        "s3drive/data/a",
        1,
        1,
        0,
        vec![f.ref_of(0, 1, 1_000, ChunkEncoding::Raw)],
        NOW,
    );
    f.commit(
        "s3drive/data/a",
        1,
        2,
        1,
        vec![f.ref_of(0, 2, 2_000, ChunkEncoding::Raw)],
        NOW + 10,
    );
    f.snapshot("snap-1", "s3drive/data/a", 1, 1);

    let plan = f.mark(NOW + 100).await;
    assert_eq!(plan.candidates, 0, "the active snapshot pins the old chunk");

    let report = f.sweep(NOW + GRACE + 100, GRACE).await;
    assert_eq!(report, Default::default());
    assert!(f.deleter.calls().is_empty());
    assert!(f.chunk_exists(1));
    assert!(f.chunk_exists(2));
    assert_eq!(f.piece_count(1), 1);
    assert_eq!(f.refs_of("s3drive/data/a", 1).len(), 1);
    assert_eq!(f.refs_of("s3drive/data/a", 2).len(), 1);
    assert_eq!(f.indexed_used("m1"), 3_000);
}

#[tokio::test]
async fn sweep_rechecks_a_snapshot_created_between_mark_and_sweep() {
    let f = Fixture::new("gc-reclaim-snapshot-race");
    f.add_raw_chunk(1, 1_000, "m1", Some("\"e1\""));
    f.add_raw_chunk(2, 2_000, "m1", Some("\"e2\""));
    f.commit(
        "s3drive/data/a",
        1,
        1,
        0,
        vec![f.ref_of(0, 1, 1_000, ChunkEncoding::Raw)],
        NOW,
    );
    f.commit(
        "s3drive/data/a",
        1,
        2,
        1,
        vec![f.ref_of(0, 2, 2_000, ChunkEncoding::Raw)],
        NOW + 10,
    );
    let plan = f.mark(NOW + 100).await;
    assert_eq!(plan.candidates, 1);

    // a snapshot pins the old generation after mark, before sweep
    f.snapshot("snap-race", "s3drive/data/a", 1, 1);

    let report = f.sweep(NOW + GRACE + 100, GRACE).await;
    assert_eq!(report.swept_chunks, 0);
    assert_eq!(report.protected_again, 1);
    assert!(f.deleter.calls().is_empty());
    assert!(f.chunk_exists(1));
    assert_eq!(f.piece_count(1), 1);
    assert_eq!(f.refs_of("s3drive/data/a", 1).len(), 1);
    assert!(f.candidate(1).is_none());
}

#[tokio::test]
async fn sweep_ec_refs_wait_for_the_last_shard_and_then_go_with_the_chunk() {
    let f = Fixture::new("gc-reclaim-ec");
    f.add_ec_chunk(1, 1_000, Some("\"e1\""));
    f.commit(
        "s3drive/data/dead",
        1,
        1,
        0,
        vec![f.ref_of(0, 1, 1_000, ChunkEncoding::Ec42)],
        NOW,
    );
    f.tombstone("s3drive/data/dead", 1, NOW + 10);
    f.deleter.script(
        "m3",
        2,
        &ec_physical(1, 2),
        vec![deferred_unavailable(), PieceDeleteOutcome::Deleted],
    );
    f.mark(NOW + 100).await;

    let first = f.sweep(NOW + GRACE + 100, GRACE).await;
    assert_eq!(first.swept_pieces, 2);
    assert_eq!(first.swept_chunks, 0);
    assert_eq!(first.deferred, 1);
    assert!(f.chunk_exists(1), "the chunk row waits for the last shard");
    assert_eq!(
        f.refs_of("s3drive/data/dead", 1).len(),
        1,
        "refs are pruned only together with the chunk"
    );
    assert_eq!(f.candidate(1).unwrap().attempts, 1);

    let second = f.sweep(NOW + 2 * GRACE, GRACE).await;
    assert_eq!(second.swept_pieces, 4);
    assert_eq!(second.swept_chunks, 1);
    assert_eq!(second.bytes_freed, 1_000);
    assert!(!f.chunk_exists(1));
    assert!(f.refs_of("s3drive/data/dead", 1).is_empty());
    for member in ["m1", "m2", "m3", "m4", "m5", "m6"] {
        assert_eq!(f.indexed_used(member), 0);
    }
}
