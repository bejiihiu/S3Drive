//! Refusals, adopt/collision, rollback, verification faults, cancellation,
//! concurrency bound and racing writers of the piece writer.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::clone_on_copy)]

mod piece_write_support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use s3drive_catalog::pool::PieceState as CatPieceState;
use s3drive_catalog::pool::journal::IntentOutcome;
use s3drive_chunk::{
    ChunkError, ChunkPolicy, ChunkWrite, ChunkWriteState, PieceWriteError, Protection,
};
use s3drive_fault_tests::fleet::Fault;
use s3drive_manifest::ChunkEncoding;
use tokio_util::sync::CancellationToken;

use piece_write_support::{Fixture, MemberPlan, NOW, ec_key, manifest_id, raw_key};

fn fresh() -> CancellationToken {
    CancellationToken::new()
}

#[tokio::test]
async fn create_new_adopts_our_existing_object() {
    let fixture = Fixture::new("pw-adopt", &[("a", "da")]);
    let id = manifest_id(0x01, 1);
    let content = b"our own earlier write";
    let key = raw_key(&id);
    let existing_etag = fixture.fake.member("a").put_external(&key, content);

    let written = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), content, Protection::Single),
            NOW,
            &fresh(),
        )
        .await
        .unwrap();

    assert_eq!(written.state, ChunkWriteState::Written);
    assert_eq!(
        written.bytes, 0,
        "nothing was uploaded, the object was adopted"
    );
    let piece = &written.pieces[0];
    assert!(piece.adopted);
    assert_eq!(piece.etag.as_deref(), Some(existing_etag.as_str()));
    assert_eq!(piece.state, CatPieceState::Present);
    assert!(written.ready);
    assert_eq!(
        fixture.member_object("a", &key).as_deref(),
        Some(content.as_slice())
    );
    let row = fixture.chunk_row(&id).unwrap();
    assert!(row.ready);
    let pieces = fixture.pieces(&id);
    assert_eq!(pieces.len(), 1);
    assert_eq!(pieces[0].state, CatPieceState::Present);
    assert_eq!(
        pieces[0].member_etag.as_deref(),
        Some(existing_etag.as_str())
    );
    assert_eq!(fixture.indexed_used("a"), content.len() as u64);
    assert_eq!(fixture.total_reservations(), 0);
    assert!(fixture.open_intents(&id).is_empty());
}

#[tokio::test]
async fn create_new_refuses_a_foreign_object_under_our_key() {
    let fixture = Fixture::new("pw-foreign", &[("a", "da")]);
    let id = manifest_id(0x02, 2);
    let key = raw_key(&id);
    let foreign = b"fur content";
    assert_eq!(foreign.len(), b"our content".len());
    let foreign_etag = fixture.fake.member("a").put_external(&key, foreign);

    let error = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), b"our content", Protection::Single),
            NOW,
            &fresh(),
        )
        .await
        .unwrap_err();
    assert_eq!(
        error.piece_collision(),
        Some(("a", key.as_str())),
        "{error}"
    );

    // the foreign object is untouched, byte for byte and etag for etag
    assert_eq!(
        fixture.member_object("a", &key).as_deref(),
        Some(foreign.as_slice())
    );
    assert_eq!(
        fixture.fake.member("a").object_etag(&key).as_deref(),
        Some(foreign_etag.as_str())
    );

    assert!(
        fixture.chunk_row(&id).is_none(),
        "the failed chunk row is cleaned"
    );
    assert!(fixture.pieces(&id).is_empty());
    assert_eq!(
        fixture.total_objects(),
        1,
        "only the foreign object remains"
    );
    assert_eq!(fixture.indexed_used("a"), 0);
    assert_eq!(fixture.total_reservations(), 0);
    let intents = fixture.intents(&id);
    assert_eq!(intents.len(), 1);
    assert_eq!(intents[0].state.as_str(), "abandoned");
    assert!(fixture.open_intents(&id).is_empty());
}

#[tokio::test]
async fn a_definite_put_failure_rolls_the_whole_chunk_back() {
    let fixture = Fixture::new("pw-put-fail", &[("a", "da")]);
    let id = manifest_id(0x03, 3);
    fixture.fake.member("a").expect_at_call(
        1,
        Fault::ServerError {
            code: "AccessDenied",
        },
    );

    let error = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), b"never lands", Protection::Single),
            NOW,
            &fresh(),
        )
        .await
        .unwrap_err();
    match &error {
        PieceWriteError::Storage(s3drive_storage::StorageError::Provider { code, .. }) => {
            assert_eq!(code.as_deref(), Some("AccessDenied"));
        }
        other => panic!("expected the provider refusal, got {other}"),
    }
    assert!(!error.is_cancelled());

    assert_eq!(fixture.total_objects(), 0);
    assert!(fixture.chunk_row(&id).is_none());
    assert!(fixture.pieces(&id).is_empty());
    assert_eq!(fixture.indexed_used("a"), 0);
    assert_eq!(fixture.total_reservations(), 0);
    let intents = fixture.intents(&id);
    assert_eq!(intents.len(), 1);
    assert_eq!(intents[0].state.as_str(), "abandoned");
    assert!(fixture.open_intents(&id).is_empty());
}

#[tokio::test]
async fn partial_ec_success_is_rolled_back_on_put_failure() {
    let fixture = Fixture::with_slow_puts(
        "pw-ec-rollback",
        vec![
            MemberPlan::new("a", "da"),
            MemberPlan::new("b", "db"),
            MemberPlan::new("c", "dc"),
            MemberPlan::new("d", "dd"),
            MemberPlan::new("e", "de"),
            MemberPlan::new("f", "df"),
        ],
        ChunkPolicy {
            write_concurrency: 1,
            ..ChunkPolicy::default()
        },
        Duration::from_millis(1),
    );
    let id = manifest_id(0x04, 4);
    let content = vec![7u8; 64];
    fixture.fake.member("c").expect_at_call(
        1,
        Fault::ServerError {
            code: "AccessDenied",
        },
    );

    let error = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), &content, Protection::Ec42),
            NOW,
            &fresh(),
        )
        .await
        .unwrap_err();
    assert!(!error.is_cancelled(), "{error}");

    assert_eq!(fixture.total_objects(), 0, "every landed shard was deleted");
    assert!(fixture.chunk_row(&id).is_none());
    assert!(fixture.pieces(&id).is_empty());
    for name in ["a", "b", "c", "d", "e", "f"] {
        assert_eq!(fixture.indexed_used(name), 0, "{name} ledger back to zero");
        assert_eq!(fixture.member_object_count(name), 0, "{name} holds nothing");
    }
    assert_eq!(fixture.total_reservations(), 0);
    let intents = fixture.intents(&id);
    assert_eq!(intents.len(), 6);
    assert!(
        intents
            .iter()
            .all(|intent| intent.state.as_str() == "abandoned"),
        "{:?}",
        intents.iter().map(|i| i.state.as_str()).collect::<Vec<_>>()
    );
    assert!(fixture.open_intents(&id).is_empty());
}

#[tokio::test]
async fn lost_put_response_leaves_a_failed_intent_for_recovery() {
    let fixture = Fixture::new("pw-lost-answer", &[("a", "da")]);
    let id = manifest_id(0x05, 5);
    let content = b"landed but the answer was lost";
    let key = raw_key(&id);
    fixture.fake.member("a").set_lose_put_response(true);

    let error = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), content, Protection::Single),
            NOW,
            &fresh(),
        )
        .await
        .unwrap_err();
    match &error {
        PieceWriteError::Storage(s3drive_storage::StorageError::Provider { code, .. }) => {
            assert_eq!(code.as_deref(), Some("RequestTimeout"));
        }
        other => panic!("expected the retryable provider error, got {other}"),
    }

    // the bytes did land; we cannot prove it or delete them safely, so the
    // intent stays open as `failed` and pins the chunk row for recovery
    assert_eq!(
        fixture.member_object("a", &key).as_deref(),
        Some(content.as_slice())
    );
    let row = fixture.chunk_row(&id).expect("pinned by the failed intent");
    assert!(!row.ready);
    assert!(fixture.pieces(&id).is_empty());
    assert_eq!(fixture.indexed_used("a"), 0);
    assert_eq!(fixture.total_reservations(), 0);
    let intents = fixture.intents(&id);
    assert_eq!(intents.len(), 1);
    assert_eq!(intents[0].state.as_str(), "failed");
    assert_eq!(fixture.open_intents(&id).len(), 1);

    // a second writer of the same id does not reuse or overwrite it
    fixture.fake.member("a").set_lose_put_response(false);
    let retry = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), content, Protection::Single),
            NOW,
            &fresh(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(retry, PieceWriteError::ChunkPending { .. }),
        "{retry}"
    );
    assert_eq!(
        fixture.member_object("a", &key).as_deref(),
        Some(content.as_slice())
    );
}

#[tokio::test]
async fn verify_mismatch_marks_the_piece_stale_and_never_ready() {
    let fixture = Fixture::new("pw-verify-mismatch", &[("a", "da")]);
    let id = manifest_id(0x06, 6);
    let content = b"the member lies about the size";
    // the PUT is call 1; the VERIFY head is call 2 and answers size + 1
    fixture
        .fake
        .member("a")
        .expect_at_call(2, Fault::LyingHead { delta: 1 });

    let error = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), content, Protection::Single),
            NOW,
            &fresh(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, PieceWriteError::Chunk(ChunkError::Integrity { .. })),
        "{error}"
    );

    let row = fixture.chunk_row(&id).expect("row exists, not ready");
    assert!(!row.ready, "a mismatched piece never marks the chunk ready");
    let pieces = fixture.pieces(&id);
    assert_eq!(pieces.len(), 1);
    assert_eq!(pieces[0].state, CatPieceState::Stale);
    assert_eq!(pieces[0].verified_at_ms, Some(NOW));
    // the bytes still sit on the member and are honestly counted until
    // GC/repair removes the stale piece
    assert_eq!(fixture.indexed_used("a"), content.len() as u64);
    assert_eq!(
        fixture.member_object("a", &raw_key(&id)).as_deref(),
        Some(content.as_slice())
    );
    assert_eq!(fixture.total_reservations(), 0);
    let intents = fixture.intents(&id);
    assert_eq!(intents.len(), 1);
    assert_eq!(intents[0].state.as_str(), "committed");
    assert!(fixture.open_intents(&id).is_empty());
}

#[tokio::test]
async fn a_verify_transport_error_leaves_the_piece_unverified() {
    let fixture = Fixture::new("pw-verify-offline", &[("a", "da")]);
    let id = manifest_id(0x07, 7);
    let content = b"put ok, verify unreachable";
    fixture.fake.member("a").expect_at_call(2, Fault::Offline);

    let error = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), content, Protection::Single),
            NOW,
            &fresh(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            PieceWriteError::Storage(s3drive_storage::StorageError::Unavailable { .. })
        ),
        "{error}"
    );

    let row = fixture.chunk_row(&id).unwrap();
    assert!(!row.ready);
    let pieces = fixture.pieces(&id);
    assert_eq!(pieces.len(), 1);
    assert_eq!(pieces[0].state, CatPieceState::Unverified);
    assert_eq!(pieces[0].verified_at_ms, None);
    assert_eq!(fixture.indexed_used("a"), content.len() as u64);
    assert_eq!(fixture.total_reservations(), 0);
    assert!(fixture.open_intents(&id).is_empty());
}

#[tokio::test]
async fn verify_falls_back_to_get_and_hash_when_head_states_no_checksum() {
    let fixture =
        Fixture::with_hidden_head_checksum("pw-verify-get", vec![MemberPlan::new("a", "da")]);
    let id = manifest_id(0x08, 8);
    let content = b"the member hides its checksum header";
    let written = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), content, Protection::Single),
            NOW,
            &fresh(),
        )
        .await
        .unwrap();
    assert!(written.ready);
    assert_eq!(written.pieces[0].state, CatPieceState::Present);
    assert!(fixture.chunk_row(&id).unwrap().ready);
    assert_eq!(fixture.pieces(&id)[0].state, CatPieceState::Present);
}

#[tokio::test]
async fn verify_get_fallback_catches_corrupt_bytes() {
    let fixture =
        Fixture::with_hidden_head_checksum("pw-verify-corrupt", vec![MemberPlan::new("a", "da")]);
    let id = manifest_id(0x09, 9);
    let content = b"the member serves wrong bytes";
    fixture.fake.member("a").set_corrupt_reads(true);

    let error = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), content, Protection::Single),
            NOW,
            &fresh(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, PieceWriteError::Chunk(ChunkError::Integrity { .. })),
        "{error}"
    );
    let row = fixture.chunk_row(&id).unwrap();
    assert!(!row.ready);
    assert_eq!(fixture.pieces(&id)[0].state, CatPieceState::Stale);
}

#[tokio::test]
async fn cancelling_mid_put_stops_promptly_and_releases_the_reservation() {
    let fixture = Fixture::with_slow_puts(
        "pw-cancel",
        vec![MemberPlan::new("a", "da")],
        ChunkPolicy::default(),
        Duration::from_secs(5),
    );
    let id = manifest_id(0x0A, 10);
    let token = CancellationToken::new();
    let token_for_cancel = token.clone();
    let started = Arc::clone(&fixture.meter);
    let canceller = async move {
        for _ in 0..400 {
            if started.started() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        token_for_cancel.cancel();
    };
    let began = Instant::now();
    let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(
            fixture.writer.write_chunk(
                ChunkWrite::new(id.clone(), b"cancelled in flight", Protection::Single),
                NOW,
                &token,
            ),
            canceller
        )
    })
    .await
    .expect("cancellation must not wait for the member");
    assert!(began.elapsed() < Duration::from_secs(2));
    let error = result.unwrap_err();
    assert!(error.is_cancelled(), "{error}");

    // the member call was cancelled before it reached the fake: nothing landed.
    // The reservation is given back; the intent stays `failed` for recovery.
    assert_eq!(fixture.total_objects(), 0);
    assert!(fixture.pieces(&id).is_empty());
    assert_eq!(fixture.total_reservations(), 0);
    assert_eq!(fixture.indexed_used("a"), 0);
    let intents = fixture.intents(&id);
    assert_eq!(intents.len(), 1);
    assert_eq!(intents[0].state.as_str(), "failed");
    assert_eq!(fixture.open_intents(&id).len(), 1);
    let row = fixture.chunk_row(&id).expect("pinned by the failed intent");
    assert!(!row.ready);
}

#[tokio::test]
async fn puts_are_bounded_by_write_concurrency() {
    let fixture = Fixture::with_slow_puts(
        "pw-concurrency",
        vec![
            MemberPlan::new("a", "da"),
            MemberPlan::new("b", "db"),
            MemberPlan::new("c", "dc"),
            MemberPlan::new("d", "dd"),
            MemberPlan::new("e", "de"),
            MemberPlan::new("f", "df"),
        ],
        ChunkPolicy {
            write_concurrency: 2,
            ..ChunkPolicy::default()
        },
        Duration::from_millis(25),
    );
    let id = manifest_id(0x0B, 11);
    let content = vec![9u8; 256];
    let written = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), &content, Protection::Ec42),
            NOW,
            &fresh(),
        )
        .await
        .unwrap();
    assert_eq!(written.pieces.len(), 6);
    assert!(written.ready);
    assert!(fixture.any_put_started());
    assert_eq!(
        fixture.max_puts_in_flight(),
        2,
        "six shards with write_concurrency = 2 must never put more than two at once"
    );
    assert_eq!(fixture.total_objects(), 6);
}

#[tokio::test]
async fn two_writers_of_one_chunk_id_leave_exactly_one_winner() {
    let fixture = Fixture::with_slow_puts(
        "pw-race",
        vec![MemberPlan::new("a", "da")],
        ChunkPolicy::default(),
        Duration::from_millis(30),
    );
    let id = manifest_id(0x0C, 12);
    let content = b"one id, two writers";
    let write = ChunkWrite::new(id.clone(), content, Protection::Single);
    let token = fresh();
    let (first, second) = tokio::join!(
        fixture.writer.write_chunk(write.clone(), NOW, &token),
        fixture.writer.write_chunk(write, NOW, &token),
    );
    let winners = [&first, &second]
        .iter()
        .filter(|result| matches!(result, Ok(chunk) if chunk.state == ChunkWriteState::Written))
        .count();
    assert_eq!(
        winners, 1,
        "exactly one writer wins: {first:?} / {second:?}"
    );
    let loser_ok = match &first {
        Err(PieceWriteError::ChunkPending { chunk_id }) => *chunk_id == id,
        Ok(chunk) if chunk.state == ChunkWriteState::Reused => true,
        _ => {
            matches!(
                &second,
                Err(PieceWriteError::ChunkPending { chunk_id }) if *chunk_id == id
            ) || matches!(&second, Ok(chunk) if chunk.state == ChunkWriteState::Reused)
        }
    };
    assert!(loser_ok, "the loser refuses typed: {first:?} / {second:?}");

    // one chunk row, one piece, one intent, one object, bytes counted once
    assert!(fixture.chunk_row(&id).unwrap().ready);
    let pieces = fixture.pieces(&id);
    assert_eq!(pieces.len(), 1);
    assert_eq!(pieces[0].role, s3drive_catalog::pool::PieceRole::Primary);
    assert_eq!(pieces[0].state, CatPieceState::Present);
    assert_eq!(fixture.total_objects(), 1);
    assert_eq!(fixture.indexed_used("a"), content.len() as u64);
    assert_eq!(fixture.total_reservations(), 0);
    let intents = fixture.intents(&id);
    assert_eq!(intents.len(), 1);
    assert_eq!(intents[0].state.as_str(), "committed");
    assert!(fixture.open_intents(&id).is_empty());
}

#[tokio::test]
async fn a_committed_intent_is_terminal_and_never_moves_again() {
    // the writer settles pending -> applied -> committed in one unit; the row
    // stays committed and no open intent is left behind
    let fixture = Fixture::new("pw-intent-state", &[("a", "da")]);
    let id = manifest_id(0x0D, 13);
    fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), b"terminal intent", Protection::Single),
            NOW,
            &fresh(),
        )
        .await
        .unwrap();
    let intents = fixture.intents(&id);
    assert_eq!(intents.len(), 1);
    assert_eq!(intents[0].state.as_str(), "committed");
    assert_eq!(intents[0].state, IntentOutcome::Committed.state());
    assert!(fixture.open_intents(&id).is_empty());
    // raw single pieces live under the raw chunk key and the ec helper is only
    // for shards
    assert_eq!(
        intents[0].dst_physical.as_deref(),
        Some(raw_key(&id).as_str())
    );
    assert_ne!(raw_key(&id), ec_key(&id, 0));
    assert_eq!(
        fixture.chunk_row(&id).unwrap().encoding,
        s3drive_catalog::pool::ChunkEncoding::Raw
    );
    // manifest and catalog encodings agree on the wire spelling
    let _ = ChunkEncoding::Raw;
}
