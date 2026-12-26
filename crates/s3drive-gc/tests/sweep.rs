//! T29 sweep: grace, re-check, conditional piece deletes, ledger deltas,
//! partial shard deletes, crash resume and idempotency.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::{
    Fixture, NOW, cancelled, chunk, chunk_hex, default_limits, ec_physical, raw_physical,
};
use s3drive_catalog::pool::journal::{NewPieceIntent, begin_piece_intent};
use s3drive_catalog::pool::model::ChunkEncoding;
use s3drive_catalog::pool::model::PieceOp;
use s3drive_gc::{DeferReason, GcError, GcLimits, PieceDeleteOutcome};

const GRACE: u64 = 1_000;

fn deferred_unavailable() -> PieceDeleteOutcome {
    PieceDeleteOutcome::Deferred(DeferReason::Unavailable("offline".to_owned()))
}

#[tokio::test]
async fn sweep_deletes_a_due_chunk_under_its_recorded_etag() {
    let f = Fixture::new("gc-sweep-basic");
    f.add_raw_chunk(1, 1_000, "m1", Some("\"e1\""));
    assert_eq!(f.indexed_used("m1"), 1_000);
    let plan = f.mark(NOW).await;
    assert_eq!(plan.candidates, 1);

    let report = f.sweep(NOW + GRACE, GRACE).await;
    assert_eq!(report.swept_chunks, 1);
    assert_eq!(report.swept_pieces, 1);
    assert_eq!(report.bytes_freed, 1_000);
    assert_eq!(report.deferred, 0);
    assert_eq!(report.errors, 0);
    assert_eq!(report.marked, 0);
    assert_eq!(report.protected_again, 0);
    assert_eq!(report.orphan_manifests, 0);
    assert_eq!(report.orphan_heads, 0);

    // the deleter saw the recorded etag, member, key and index
    let calls = f.deleter.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].chunk_id, chunk(1));
    assert_eq!(calls[0].piece_index, 0);
    assert_eq!(calls[0].member_id, "m1");
    assert_eq!(calls[0].physical_key, raw_physical(1));
    assert_eq!(calls[0].etag, "\"e1\"");

    // catalog: chunk and candidate gone, ledger dropped, intent committed
    assert!(!f.chunk_exists(1));
    assert!(f.candidate(1).is_none());
    assert_eq!(f.piece_count(1), 0);
    assert_eq!(f.indexed_used("m1"), 0);
    assert_eq!(
        f.all_intents(1),
        vec![("delete_piece".to_owned(), "committed".to_owned(), 0)]
    );
}

#[tokio::test]
async fn sweep_waits_for_the_grace_boundary() {
    let f = Fixture::new("gc-sweep-grace");
    f.add_raw_chunk(1, 1_000, "m1", Some("\"e1\""));
    f.mark(NOW).await;

    // one millisecond short of the grace: nothing is due
    let early = f.sweep(NOW + GRACE - 1, GRACE).await;
    assert_eq!(early, Default::default());
    assert!(f.chunk_exists(1));
    assert!(f.candidate(1).is_some());
    assert!(f.deleter.calls().is_empty());

    // exactly at the boundary (`marked_at <= now - grace`) the candidate is due
    let on_time = f.sweep(NOW + GRACE, GRACE).await;
    assert_eq!(on_time.swept_chunks, 1);
    assert_eq!(on_time.bytes_freed, 1_000);

    // a future-stamped candidate is never due, even with a zero grace
    let g = Fixture::new("gc-sweep-future");
    g.add_raw_chunk(2, 500, "m1", Some("\"e2\""));
    g.mark(NOW).await;
    g.write(|tx| {
        tx.execute(
            "UPDATE chunk_gc_candidates SET marked_at_ms = ?2 WHERE chunk_id = ?1",
            rusqlite::params![chunk_hex(2), (NOW + 10_000) as i64],
        )?;
        Ok(())
    });
    let report = g.sweep(NOW + 5_000, 0).await;
    assert_eq!(report.swept_chunks, 0);
    assert!(g.chunk_exists(2));
}

#[tokio::test]
async fn sweep_rechecks_reachability_and_unmarks_a_newly_referenced_chunk() {
    let f = Fixture::new("gc-sweep-recheck");
    f.add_raw_chunk(1, 1_000, "m1", Some("\"e1\""));
    f.mark(NOW).await;
    assert!(f.candidate(1).is_some());

    // a commit lands between mark and sweep and references the chunk
    f.commit(
        "s3drive/data/a",
        1,
        1,
        0,
        vec![f.ref_of(0, 1, 1_000, ChunkEncoding::Raw)],
        NOW + 10,
    );

    let report = f.sweep(NOW + GRACE, GRACE).await;
    assert_eq!(report.swept_chunks, 0);
    assert_eq!(report.swept_pieces, 0);
    assert_eq!(report.protected_again, 1);
    assert_eq!(report.deferred, 0);
    assert!(f.deleter.calls().is_empty());
    assert!(f.chunk_exists(1));
    assert_eq!(f.piece_count(1), 1);
    assert_eq!(f.indexed_used("m1"), 1_000);
    assert!(
        f.candidate(1).is_none(),
        "the recheck unmarked the candidate"
    );
}

#[tokio::test]
async fn sweep_defers_a_piece_without_an_etag_and_never_calls_the_deleter() {
    let f = Fixture::new("gc-sweep-no-etag");
    f.add_raw_chunk(1, 1_000, "m1", None);
    f.mark(NOW).await;

    let report = f.sweep(NOW + GRACE, GRACE).await;
    assert_eq!(report.swept_chunks, 0);
    assert_eq!(report.swept_pieces, 0);
    assert_eq!(report.deferred, 1);
    assert_eq!(report.errors, 0);
    assert!(
        f.deleter.calls().is_empty(),
        "no blind delete without an etag"
    );
    assert!(f.chunk_exists(1));
    assert_eq!(f.piece_count(1), 1);
    assert_eq!(f.indexed_used("m1"), 1_000);
    let row = f.candidate(1).unwrap();
    assert_eq!(row.attempts, 1);
    assert_eq!(row.last_check_ms, Some(NOW + GRACE));
    assert_eq!(row.marked_at_ms, NOW, "a defer does not restart the grace");
    assert!(f.all_intents(1).is_empty(), "no intent without an etag");
}

#[tokio::test]
async fn sweep_defers_when_the_member_does_not_confirm_conditional_delete() {
    use s3drive_storage::ConditionalWriteSupport;

    for (index, support) in [
        ConditionalWriteSupport::Unknown,
        ConditionalWriteSupport::Unavailable,
    ]
    .into_iter()
    .enumerate()
    {
        let f = Fixture::new(&format!("gc-sweep-no-cond-del-{index}"));
        f.add_raw_chunk(1, 1_000, "m1", Some("\"e1\""));
        f.mark(NOW).await;
        f.deleter.set_conditional_delete("m1", support);

        let report = f.sweep(NOW + GRACE, GRACE).await;
        assert_eq!(report.swept_chunks, 0, "{support:?}");
        assert_eq!(report.swept_pieces, 0, "{support:?}");
        assert_eq!(report.deferred, 1, "{support:?}");
        assert_eq!(report.errors, 0, "{support:?}");
        assert!(
            f.deleter.calls().is_empty(),
            "a member that cannot delete under If-Match must never be called ({support:?})"
        );
        assert!(f.chunk_exists(1), "{support:?}");
        assert_eq!(f.piece_count(1), 1, "{support:?}");
        assert_eq!(f.indexed_used("m1"), 1_000, "{support:?}");
        assert!(
            f.all_intents(1).is_empty(),
            "no delete intent is written when the delete could not be guarded ({support:?})"
        );
        let row = f.candidate(1).unwrap();
        assert_eq!(row.attempts, 1, "{support:?}");
        assert_eq!(row.marked_at_ms, NOW, "{support:?}");
    }
}

#[tokio::test]
async fn sweep_defers_an_offline_member_and_the_retry_reuses_the_intent() {
    let f = Fixture::new("gc-sweep-offline");
    f.add_raw_chunk(1, 1_000, "m1", Some("\"e1\""));
    f.mark(NOW).await;
    let physical = raw_physical(1);
    f.deleter.script(
        "m1",
        0,
        &physical,
        vec![deferred_unavailable(), PieceDeleteOutcome::Deleted],
    );

    let first = f.sweep(NOW + GRACE, GRACE).await;
    assert_eq!(first.swept_chunks, 0);
    assert_eq!(first.swept_pieces, 0);
    assert_eq!(first.deferred, 1);
    assert_eq!(first.errors, 0);
    assert!(f.chunk_exists(1));
    assert_eq!(f.indexed_used("m1"), 1_000);
    let row = f.candidate(1).unwrap();
    assert_eq!(row.attempts, 1);
    assert_eq!(row.last_check_ms, Some(NOW + GRACE));
    // the intent is left pending for recovery, not failed
    assert_eq!(
        f.intents(1),
        vec![(
            "delete_piece".to_owned(),
            "pending".to_owned(),
            Some("\"e1\"".to_owned())
        )]
    );

    let second = f.sweep(NOW + 2 * GRACE, GRACE).await;
    assert_eq!(second.swept_chunks, 1);
    assert_eq!(second.swept_pieces, 1);
    assert_eq!(second.deferred, 0);
    assert!(!f.chunk_exists(1));
    assert_eq!(f.indexed_used("m1"), 0);
    assert_eq!(
        f.all_intents(1),
        vec![("delete_piece".to_owned(), "committed".to_owned(), 0)],
        "the retry reused the pending intent instead of writing a second one"
    );
    assert_eq!(f.deleter.calls().len(), 2);
}

#[tokio::test]
async fn sweep_condition_failure_defers_and_marks_the_intent_failed() {
    let f = Fixture::new("gc-sweep-changed");
    f.add_raw_chunk(1, 1_000, "m1", Some("\"e1\""));
    f.mark(NOW).await;
    f.deleter
        .script("m1", 0, &raw_physical(1), vec![PieceDeleteOutcome::Changed]);

    let report = f.sweep(NOW + GRACE, GRACE).await;
    assert_eq!(report.deferred, 1);
    assert_eq!(report.errors, 0);
    assert_eq!(report.swept_pieces, 0);
    assert!(f.chunk_exists(1));
    assert_eq!(f.piece_count(1), 1);
    assert_eq!(f.indexed_used("m1"), 1_000);
    assert_eq!(f.candidate(1).unwrap().attempts, 1);
    assert_eq!(f.intents(1).len(), 1);
    assert_eq!(f.intents(1)[0].1, "failed");
}

#[tokio::test]
async fn sweep_hard_failure_counts_an_error_and_leaves_the_candidate() {
    let f = Fixture::new("gc-sweep-error");
    f.add_raw_chunk(1, 1_000, "m1", Some("\"e1\""));
    f.mark(NOW).await;
    f.deleter.script(
        "m1",
        0,
        &raw_physical(1),
        vec![PieceDeleteOutcome::Failed("boom".to_owned())],
    );

    let report = f.sweep(NOW + GRACE, GRACE).await;
    assert_eq!(report.deferred, 1);
    assert_eq!(report.errors, 1);
    assert_eq!(report.swept_pieces, 0);
    assert!(f.chunk_exists(1));
    assert_eq!(f.candidate(1).unwrap().attempts, 1);
    assert_eq!(f.intents(1)[0].1, "failed");
}

#[tokio::test]
async fn sweep_treats_not_found_as_a_confirmed_delete() {
    let f = Fixture::new("gc-sweep-notfound");
    f.add_raw_chunk(1, 1_000, "m1", Some("\"e1\""));
    f.mark(NOW).await;
    f.deleter.script(
        "m1",
        0,
        &raw_physical(1),
        vec![PieceDeleteOutcome::NotFound],
    );

    let report = f.sweep(NOW + GRACE, GRACE).await;
    assert_eq!(report.swept_chunks, 1);
    assert_eq!(report.swept_pieces, 1);
    assert_eq!(report.bytes_freed, 1_000);
    assert!(!f.chunk_exists(1));
    assert_eq!(f.indexed_used("m1"), 0);
}

#[tokio::test]
async fn sweep_mirror_2_deletes_both_pieces_and_drops_both_ledgers() {
    let f = Fixture::new("gc-sweep-mirror");
    f.add_mirror_chunk(1, 1_000, Some("\"e1\""));
    assert_eq!(f.indexed_used("m1"), 1_000);
    assert_eq!(f.indexed_used("m2"), 1_000);
    f.mark(NOW).await;

    let report = f.sweep(NOW + GRACE, GRACE).await;
    assert_eq!(report.swept_chunks, 1);
    assert_eq!(report.swept_pieces, 2);
    assert_eq!(
        report.bytes_freed, 1_000,
        "bytes_freed counts logical bytes"
    );
    assert!(!f.chunk_exists(1));
    assert_eq!(f.indexed_used("m1"), 0);
    assert_eq!(f.indexed_used("m2"), 0);
    let calls = f.deleter.calls();
    assert_eq!(calls.len(), 2);
    assert!(calls.iter().any(|call| call.member_id == "m1"));
    assert!(calls.iter().any(|call| call.member_id == "m2"));
}

#[tokio::test]
async fn sweep_partial_shard_delete_keeps_the_candidate_until_every_shard_is_gone() {
    let f = Fixture::new("gc-sweep-ec-partial");
    f.add_ec_chunk(1, 1_000, Some("\"e1\""));
    let shard_bytes = u64::from(s3drive_capacity::shard_size_for(1_000));
    for member in ["m1", "m2", "m3", "m4", "m5", "m6"] {
        assert_eq!(f.indexed_used(member), shard_bytes);
    }
    // the sixth sweep of the day (shard 2 on m3) hits an offline member first
    f.deleter.script(
        "m3",
        2,
        &ec_physical(1, 2),
        vec![deferred_unavailable(), PieceDeleteOutcome::Deleted],
    );
    f.mark(NOW).await;

    let first = f.sweep(NOW + GRACE, GRACE).await;
    // shards go in index order: 0 and 1 are confirmed, shard 2 defers and the
    // sweep stops there, leaving the rest for the next run
    assert_eq!(first.swept_pieces, 2);
    assert_eq!(first.swept_chunks, 0);
    assert_eq!(first.bytes_freed, 0);
    assert_eq!(first.deferred, 1);
    assert!(f.chunk_exists(1), "chunk row waits for the last shard");
    assert_eq!(f.piece_count(1), 4);
    for member in ["m1", "m2"] {
        assert_eq!(f.indexed_used(member), 0);
    }
    for member in ["m3", "m4", "m5", "m6"] {
        assert_eq!(f.indexed_used(member), shard_bytes);
    }
    assert_eq!(f.candidate(1).unwrap().attempts, 1);

    let second = f.sweep(NOW + 2 * GRACE, GRACE).await;
    assert_eq!(second.swept_pieces, 4);
    assert_eq!(second.swept_chunks, 1);
    assert_eq!(second.bytes_freed, 1_000);
    assert!(!f.chunk_exists(1));
    for member in ["m1", "m2", "m3", "m4", "m5", "m6"] {
        assert_eq!(f.indexed_used(member), 0);
    }
    assert!(f.candidate(1).is_none());
}

#[tokio::test]
async fn sweep_resumes_from_a_pending_intent_left_by_a_crash() {
    let f = Fixture::new("gc-sweep-resume");
    f.add_raw_chunk(1, 1_000, "m1", Some("\"e1\""));
    f.mark(NOW).await;

    // crash window: the intent was written, the member deleted the object, the
    // confirmation never happened
    let seq = f.write(|tx| {
        let intent =
            NewPieceIntent::new(PieceOp::DeletePiece, chunk(1), 0, 1_000, common::checksum())
                .source("m1")
                .source_physical(raw_physical(1))
                .source_etag("\"e1\"");
        Ok(begin_piece_intent(tx, intent, NOW)?)
    });
    assert_eq!(seq, 1);
    f.deleter.script(
        "m1",
        0,
        &raw_physical(1),
        vec![PieceDeleteOutcome::NotFound],
    );

    let report = f.sweep(NOW + GRACE, GRACE).await;
    assert_eq!(report.swept_chunks, 1);
    assert_eq!(report.swept_pieces, 1);
    assert!(!f.chunk_exists(1));
    assert_eq!(f.indexed_used("m1"), 0);
    assert_eq!(
        f.all_intents(1),
        vec![("delete_piece".to_owned(), "committed".to_owned(), 0)],
        "the pending intent was reused and committed"
    );
}

#[tokio::test]
async fn sweep_retry_with_a_new_etag_abandons_the_stale_intent() {
    let f = Fixture::new("gc-sweep-new-etag");
    f.add_raw_chunk(1, 1_000, "m1", Some("\"e1\""));
    f.mark(NOW).await;
    let physical = raw_physical(1);
    f.deleter.script(
        "m1",
        0,
        &physical,
        vec![deferred_unavailable(), PieceDeleteOutcome::Deleted],
    );
    let first = f.sweep(NOW + GRACE, GRACE).await;
    assert_eq!(first.deferred, 1);
    assert_eq!(f.intents(1)[0].2.as_deref(), Some("\"e1\""));

    // a verify pass re-stamps the piece with a new etag before the retry
    f.write(|tx| {
        s3drive_catalog::pool::piece_mark_state(
            tx,
            s3drive_catalog::pool::PieceStateMark {
                chunk_id: chunk(1),
                piece_index: 0,
                member_id: "m1".to_owned(),
                state: s3drive_catalog::pool::model::PieceState::Present,
                member_etag: Some("\"e2\"".to_owned()),
                member_size: None,
                now_ms: NOW + GRACE + 500,
            },
        )?;
        Ok(())
    });
    let second = f.sweep(NOW + 2 * GRACE, GRACE).await;
    assert_eq!(second.swept_chunks, 1);
    assert_eq!(second.deferred, 0);
    let calls = f.deleter.calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].etag, "\"e2\"");
    assert_eq!(
        f.all_intents(1),
        vec![
            ("delete_piece".to_owned(), "abandoned".to_owned(), 0),
            ("delete_piece".to_owned(), "committed".to_owned(), 0),
        ]
    );
}

#[tokio::test]
async fn sweep_twice_changes_nothing_the_second_time() {
    let f = Fixture::new("gc-sweep-idempotent");
    f.add_raw_chunk(1, 1_000, "m1", Some("\"e1\""));
    f.mark(NOW).await;
    let first = f.sweep(NOW + GRACE, GRACE).await;
    assert_eq!(first.swept_chunks, 1);
    let seq_after_first = f.catalog.lock().unwrap().seq().unwrap();

    let second = f.sweep(NOW + 2 * GRACE, GRACE).await;
    assert_eq!(second, Default::default());
    assert_eq!(f.deleter.calls().len(), 1);
    assert_eq!(f.catalog.lock().unwrap().seq().unwrap(), seq_after_first);
}

#[tokio::test]
async fn sweep_honours_cancellation_before_and_during_the_run() {
    let f = Fixture::new("gc-sweep-cancel");
    f.add_raw_chunk(1, 1_000, "m1", Some("\"e1\""));
    f.mark(NOW).await;

    let refused = s3drive_gc::sweep(
        &f.ctx(),
        NOW + GRACE,
        GRACE,
        &default_limits(),
        &cancelled(),
    )
    .await;
    assert!(matches!(refused, Err(GcError::Cancelled)));
    assert!(f.deleter.calls().is_empty());
    assert!(f.candidate(1).is_some());

    // the token fires while the member call is in flight: the run stops, the
    // intent stays pending for recovery, nothing is counted as swept
    f.deleter.script(
        "m1",
        0,
        &raw_physical(1),
        vec![PieceDeleteOutcome::Cancelled],
    );
    let token = tokio_util::sync::CancellationToken::new();
    let report = s3drive_gc::sweep(&f.ctx(), NOW + GRACE, GRACE, &default_limits(), &token)
        .await
        .unwrap();
    assert_eq!(report.swept_pieces, 0);
    assert_eq!(report.swept_chunks, 0);
    assert_eq!(report.deferred, 0);
    assert!(f.chunk_exists(1));
    assert_eq!(f.intents(1)[0].1, "pending");
    assert_eq!(f.candidate(1).unwrap().attempts, 0);
}

#[tokio::test]
async fn sweep_limits_bound_candidates_and_pieces_and_refuse_bad_values() {
    let f = Fixture::new("gc-sweep-limits");
    for n in 1..=3 {
        f.add_raw_chunk(n, 100, "m1", Some("\"e\""));
    }
    f.mark(NOW).await;

    // two candidates per run: the third stays due for the next run
    let two = GcLimits {
        max_candidates: 2,
        max_pieces: 10,
    };
    let first = s3drive_gc::sweep(&f.ctx(), NOW + GRACE, GRACE, &two, &cancelled_or_fresh())
        .await
        .unwrap();
    assert_eq!(first.swept_chunks, 2);
    assert!(f.chunk_exists(3));
    assert!(f.candidate(3).is_some());
    let second = s3drive_gc::sweep(&f.ctx(), NOW + GRACE, GRACE, &two, &cancelled_or_fresh())
        .await
        .unwrap();
    assert_eq!(second.swept_chunks, 1);
    assert!(!f.chunk_exists(3));

    // one piece per run: the second candidate is not even touched
    let g = Fixture::new("gc-sweep-piece-budget");
    for n in 1..=2 {
        g.add_raw_chunk(n, 100, "m1", Some("\"e\""));
    }
    g.mark(NOW).await;
    let one_piece = GcLimits {
        max_candidates: 10,
        max_pieces: 1,
    };
    let limited = s3drive_gc::sweep(
        &g.ctx(),
        NOW + GRACE,
        GRACE,
        &one_piece,
        &cancelled_or_fresh(),
    )
    .await
    .unwrap();
    assert_eq!(limited.swept_chunks, 1);
    assert_eq!(limited.swept_pieces, 1);
    assert_eq!(
        g.candidate(2).unwrap().attempts,
        0,
        "budget stop is not a defer"
    );

    // bad limits are typed refusals
    for bad in [
        GcLimits {
            max_candidates: 0,
            max_pieces: 1,
        },
        GcLimits {
            max_candidates: s3drive_catalog::pool::gc::MAX_GC_BATCH + 1,
            max_pieces: 1,
        },
        GcLimits {
            max_candidates: 1,
            max_pieces: 0,
        },
    ] {
        let refused =
            s3drive_gc::sweep(&g.ctx(), NOW + GRACE, GRACE, &bad, &cancelled_or_fresh()).await;
        assert!(matches!(refused, Err(GcError::InvalidLimits { .. })));
    }
}

fn cancelled_or_fresh() -> tokio_util::sync::CancellationToken {
    tokio_util::sync::CancellationToken::new()
}
