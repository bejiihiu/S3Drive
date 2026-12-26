//! What one piece move does across the seam: the order the bytes go in, the
//! domain and EC quorum guards, the guarded delete, and the crash windows.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod piece_support;

use piece_support::*;

use s3drive_catalog::pool::{ChunkEncoding, PieceRole, PieceRow, PieceState};
use s3drive_core::Etag;
use s3drive_fault_tests::fleet::Fault;
use s3drive_rebalancer::piece::{MoveRequest, execute_move};
use s3drive_rebalancer::{
    MoveError, MoveOptions, Throttle, ThrottleConfig, Verification, VerifyMode,
};
use tokio_util::sync::CancellationToken;

fn throttle() -> Throttle {
    Throttle::new(ThrottleConfig::new(2, 16 * 1024 * 1024).with_max_ops(100)).unwrap()
}

fn request_for(
    chunk: &s3drive_catalog::pool::ChunkRow,
    row: &PieceRow,
    to: &str,
    bytes: u64,
) -> MoveRequest {
    MoveRequest {
        chunk_id: chunk.id.clone(),
        piece_index: row.piece_index,
        from_member: id(&row.member_id),
        to_member: id(to),
        bytes,
        checksum: row.checksum.clone(),
        physical_key: row.physical_key.clone(),
        expected_etag: row
            .member_etag
            .as_deref()
            .and_then(|raw| Etag::new(raw).ok()),
    }
}

fn fixture() -> Fixture {
    Fixture::new(
        "rebalancer-piece-move",
        &[
            ("a", "d0"),
            ("b", "d1"),
            ("c", "d2"),
            ("d", "d3"),
            ("e", "d4"),
            ("f", "d5"),
            ("g", "d6"),
        ],
    )
}

#[tokio::test]
async fn a_single_raw_piece_moves_and_the_source_goes_only_after_verify() {
    let fx = fixture();
    let bytes = b"piece-bytes-1234";
    let cid = chunk_id(0xaa, 1);
    let chunk = fx.insert_chunk(
        &cid,
        bytes.len() as u64,
        stored_checksum(bytes),
        ChunkEncoding::Raw,
        1,
    );
    let etag = fx.seed_piece(
        &chunk,
        0,
        PieceRole::Primary,
        "a",
        bytes,
        PieceState::Present,
    );
    let row = fx.pieces(&cid).remove(0);
    let request = request_for(&chunk, &row, "b", bytes.len() as u64);
    assert_eq!(request.expected_etag.as_ref().unwrap().as_str(), etag);

    let ctx = fx.ctx(MoveOptions::default());
    let outcome = execute_move(&ctx, &request, &throttle(), &CancellationToken::new())
        .await
        .unwrap();
    assert!(outcome.source_removed);
    assert!(outcome.leftover.is_none());
    assert_eq!(outcome.destination.member, "b");
    assert_eq!(outcome.bytes, bytes.len() as u64);
    assert_eq!(outcome.verified, Verification::ProviderChecksum);
    assert!(!outcome.resumed);

    // catalog: one row on the destination, ledger moved
    let pieces = fx.pieces(&cid);
    assert_eq!(pieces.len(), 1);
    assert_eq!(pieces[0].member_id, "b");
    assert_eq!(pieces[0].role, PieceRole::Primary);
    assert_eq!(pieces[0].state, PieceState::Present);
    assert_eq!(fx.member_bytes("a"), 0);
    assert_eq!(fx.member_bytes("b"), bytes.len() as u64);

    // bytes: gone from the source, identical on the destination
    let key = raw_key(&cid);
    assert!(fx.member("a").object(&key).is_none());
    assert_eq!(fx.member("b").object(&key).as_deref(), Some(&bytes[..]));
    // the intent is closed
    assert!(fx.open_intents().is_empty());
}

#[tokio::test]
async fn a_request_without_a_source_etag_is_refused_with_no_member_call() {
    let fx = fixture();
    let bytes = b"no-etag-piece";
    let cid = chunk_id(0xaa, 2);
    let chunk = fx.insert_chunk(
        &cid,
        bytes.len() as u64,
        stored_checksum(bytes),
        ChunkEncoding::Raw,
        1,
    );
    fx.seed_piece_without_etag(
        &chunk,
        0,
        PieceRole::Primary,
        "a",
        bytes,
        PieceState::Present,
    );
    let row = fx.pieces(&cid).remove(0);
    let mut request = request_for(&chunk, &row, "b", bytes.len() as u64);
    request.expected_etag = None;

    let before = fx.fleet.total_requests();
    let ctx = fx.ctx(MoveOptions::default());
    let error = execute_move(&ctx, &request, &throttle(), &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(error, MoveError::SourceEtagMissing { .. }),
        "{error}"
    );
    assert_eq!(
        fx.fleet.total_requests(),
        before,
        "no member call may happen"
    );
    assert_eq!(fx.pieces(&cid)[0].member_id, "a");
}

#[tokio::test]
async fn a_source_that_changed_under_the_move_fails_before_writing() {
    let fx = fixture();
    let bytes = b"original-bytes";
    let cid = chunk_id(0xaa, 3);
    let chunk = fx.insert_chunk(
        &cid,
        bytes.len() as u64,
        stored_checksum(bytes),
        ChunkEncoding::Raw,
        1,
    );
    fx.seed_piece(
        &chunk,
        0,
        PieceRole::Primary,
        "a",
        bytes,
        PieceState::Present,
    );
    let row = fx.pieces(&cid).remove(0);
    let request = request_for(&chunk, &row, "b", bytes.len() as u64);

    // someone rewrote the object on the member: its etag moved
    let key = raw_key(&cid);
    fx.member("a").put_external(&key, b"rewritten-bytes");

    let ctx = fx.ctx(MoveOptions::default());
    let error = execute_move(&ctx, &request, &throttle(), &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(error, MoveError::SourceChanged { .. }), "{error}");
    assert!(fx.member("b").object(&key).is_none());
    assert_eq!(fx.pieces(&cid)[0].member_id, "a");
    assert!(
        fx.open_intents().is_empty(),
        "a clean pre-write refusal abandons the intent"
    );
}

#[tokio::test]
async fn corrupt_source_bytes_are_caught_by_the_checksum_before_the_put() {
    let fx = fixture();
    let bytes = b"good-source-bytes";
    let cid = chunk_id(0xaa, 4);
    let chunk = fx.insert_chunk(
        &cid,
        bytes.len() as u64,
        stored_checksum(bytes),
        ChunkEncoding::Raw,
        1,
    );
    fx.seed_piece(
        &chunk,
        0,
        PieceRole::Primary,
        "a",
        bytes,
        PieceState::Present,
    );
    let row = fx.pieces(&cid).remove(0);
    let request = request_for(&chunk, &row, "b", bytes.len() as u64);

    fx.member("a").set_corrupt_reads(true);
    let ctx = fx.ctx(MoveOptions::default());
    let error = execute_move(&ctx, &request, &throttle(), &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(error, MoveError::SourceChanged { .. }), "{error}");
    assert!(fx.member("b").object(&raw_key(&cid)).is_none());
    assert_eq!(fx.pieces(&cid)[0].member_id, "a");
}

#[tokio::test]
async fn a_destination_that_differs_on_verify_is_taken_back_and_the_source_stays() {
    let fx = fixture();
    let bytes = b"verified-bytes-1";
    let cid = chunk_id(0xaa, 5);
    let chunk = fx.insert_chunk(
        &cid,
        bytes.len() as u64,
        stored_checksum(bytes),
        ChunkEncoding::Raw,
        1,
    );
    fx.seed_piece(
        &chunk,
        0,
        PieceRole::Primary,
        "a",
        bytes,
        PieceState::Present,
    );
    let row = fx.pieces(&cid).remove(0);
    let request = request_for(&chunk, &row, "b", bytes.len() as u64);

    // destination: put (call 1) succeeds, read-back (call 2) serves wrong bytes
    fx.member("b").expect_at_call(2, Fault::CorruptRange);
    let ctx = fx.ctx(MoveOptions {
        verify: VerifyMode::Reread,
        ..MoveOptions::default()
    });
    let error = execute_move(&ctx, &request, &throttle(), &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(error, MoveError::DestinationDiffers { .. }),
        "{error}"
    );

    // the source copy and row are untouched; the destination copy is gone
    let key = raw_key(&cid);
    assert_eq!(fx.member("a").object(&key).as_deref(), Some(&bytes[..]));
    assert!(fx.member("b").object(&key).is_none());
    assert_eq!(fx.pieces(&cid)[0].member_id, "a");
    assert!(fx.open_intents().is_empty());
}

#[tokio::test]
async fn a_destination_refusal_before_the_put_leaves_the_source_alone() {
    let fx = fixture();
    let bytes = b"refused-dest-bytes";
    let cid = chunk_id(0xaa, 6);
    let chunk = fx.insert_chunk(
        &cid,
        bytes.len() as u64,
        stored_checksum(bytes),
        ChunkEncoding::Raw,
        1,
    );
    fx.seed_piece(
        &chunk,
        0,
        PieceRole::Primary,
        "a",
        bytes,
        PieceState::Present,
    );
    let row = fx.pieces(&cid).remove(0);
    let request = request_for(&chunk, &row, "b", bytes.len() as u64);

    fx.member("b").set_offline(true);
    let ctx = fx.ctx(MoveOptions::default());
    let error = execute_move(&ctx, &request, &throttle(), &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(error, MoveError::Storage(_)), "{error}");
    assert_eq!(fx.pieces(&cid)[0].member_id, "a");
    assert_eq!(fx.member_bytes("a"), bytes.len() as u64);
    assert_eq!(fx.member_bytes("b"), 0);
}

#[tokio::test]
async fn a_lost_put_answer_is_resumed_and_adopted_after_a_restart() {
    let fx = fixture();
    let bytes = b"lost-put-answer-bytes";
    let cid = chunk_id(0xaa, 7);
    let chunk = fx.insert_chunk(
        &cid,
        bytes.len() as u64,
        stored_checksum(bytes),
        ChunkEncoding::Raw,
        1,
    );
    fx.seed_piece(
        &chunk,
        0,
        PieceRole::Primary,
        "a",
        bytes,
        PieceState::Present,
    );
    let row = fx.pieces(&cid).remove(0);
    let request = request_for(&chunk, &row, "b", bytes.len() as u64);

    // destination call 1 (put) lands the bytes then loses the answer
    fx.member("b")
        .expect_at_call(1, Fault::PutLandsThenLosesResponse);
    let ctx = fx.ctx(MoveOptions::default());
    let error = execute_move(&ctx, &request, &throttle(), &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(error, MoveError::Storage(_)), "{error}");
    assert_eq!(fx.pieces(&cid)[0].member_id, "a", "catalog did not move");
    assert!(
        fx.member("b").object(&raw_key(&cid)).is_some(),
        "bytes landed"
    );
    assert_eq!(
        fx.open_intents().len(),
        1,
        "pending intent left for recovery"
    );

    // a restart opens a fresh catalog connection and runs the same request
    let reopened = fx.ctx_reopened(MoveOptions::default());
    let outcome = execute_move(&reopened, &request, &throttle(), &CancellationToken::new())
        .await
        .unwrap();
    assert!(outcome.resumed);
    assert!(outcome.source_removed);
    assert_eq!(
        outcome.bytes_written, 0,
        "the landed copy was adopted, not rewritten"
    );
    assert_eq!(
        outcome.verified,
        Verification::Reread {
            bytes: bytes.len() as u64
        }
    );
    assert_eq!(fx.pieces(&cid)[0].member_id, "b");
    assert!(fx.member("a").object(&raw_key(&cid)).is_none());
    assert!(fx.open_intents().is_empty());
}

#[tokio::test]
async fn a_crash_between_the_swap_and_the_source_delete_finishes_on_retry() {
    let fx = fixture();
    let bytes = b"swap-then-crash";
    let cid = chunk_id(0xaa, 8);
    let chunk = fx.insert_chunk(
        &cid,
        bytes.len() as u64,
        stored_checksum(bytes),
        ChunkEncoding::Raw,
        1,
    );
    fx.seed_piece(
        &chunk,
        0,
        PieceRole::Primary,
        "a",
        bytes,
        PieceState::Present,
    );
    let row = fx.pieces(&cid).remove(0);
    let request = request_for(&chunk, &row, "b", bytes.len() as u64);

    // source member call 1 is the read, call 2 is the delete: let the delete fail
    fx.member("a").expect_at_call(2, Fault::Offline);
    let ctx = fx.ctx(MoveOptions::default());
    let first = execute_move(&ctx, &request, &throttle(), &CancellationToken::new())
        .await
        .unwrap();
    assert!(!first.source_removed);
    assert!(first.leftover.is_some());
    assert_eq!(fx.pieces(&cid)[0].member_id, "b", "the swap committed");
    assert!(
        fx.member("a").object(&raw_key(&cid)).is_some(),
        "source still holds bytes"
    );
    assert_eq!(
        fx.open_intents().len(),
        1,
        "applied intent waits for the delete"
    );

    // second run sees the source row gone, the destination row present and the
    // applied intent: it finishes the delete under the recorded etag
    let reopened = fx.ctx_reopened(MoveOptions::default());
    let outcome = execute_move(&reopened, &request, &throttle(), &CancellationToken::new())
        .await
        .unwrap();
    assert!(outcome.resumed);
    assert!(outcome.source_removed);
    assert_eq!(outcome.verified, Verification::Recorded);
    assert!(fx.member("a").object(&raw_key(&cid)).is_none());
    assert_eq!(fx.pieces(&cid)[0].member_id, "b");
    assert!(fx.open_intents().is_empty());
}

#[tokio::test]
async fn repeating_a_finished_move_writes_nothing() {
    let fx = fixture();
    let bytes = b"repeat-me";
    let cid = chunk_id(0xaa, 9);
    let chunk = fx.insert_chunk(
        &cid,
        bytes.len() as u64,
        stored_checksum(bytes),
        ChunkEncoding::Raw,
        1,
    );
    fx.seed_piece(
        &chunk,
        0,
        PieceRole::Primary,
        "a",
        bytes,
        PieceState::Present,
    );
    let row = fx.pieces(&cid).remove(0);
    let request = request_for(&chunk, &row, "b", bytes.len() as u64);

    let ctx = fx.ctx(MoveOptions::default());
    let first = execute_move(&ctx, &request, &throttle(), &CancellationToken::new())
        .await
        .unwrap();
    assert!(first.source_removed);
    let dest_before = fx.member("b").object_etag(&raw_key(&cid));
    let dest_bytes_before = fx.member("b").bytes_in();

    let second = execute_move(&ctx, &request, &throttle(), &CancellationToken::new())
        .await
        .unwrap();
    assert!(second.source_removed);
    assert!(second.resumed);
    assert_eq!(second.bytes_written, 0);
    assert_eq!(second.verified, Verification::Recorded);
    assert_eq!(fx.member("b").object_etag(&raw_key(&cid)), dest_before);
    assert_eq!(fx.member("b").bytes_in(), dest_bytes_before);
    assert_eq!(fx.pieces(&cid)[0].member_id, "b");
}

#[tokio::test]
async fn a_pre_cancelled_move_does_nothing() {
    let fx = fixture();
    let bytes = b"cancel-me";
    let cid = chunk_id(0xaa, 10);
    let chunk = fx.insert_chunk(
        &cid,
        bytes.len() as u64,
        stored_checksum(bytes),
        ChunkEncoding::Raw,
        1,
    );
    fx.seed_piece(
        &chunk,
        0,
        PieceRole::Primary,
        "a",
        bytes,
        PieceState::Present,
    );
    let row = fx.pieces(&cid).remove(0);
    let request = request_for(&chunk, &row, "b", bytes.len() as u64);

    let before = fx.fleet.total_requests();
    let token = CancellationToken::new();
    token.cancel();
    let ctx = fx.ctx(MoveOptions::default());
    let error = execute_move(&ctx, &request, &throttle(), &token)
        .await
        .unwrap_err();
    assert!(matches!(error, MoveError::Cancelled));
    assert_eq!(fx.fleet.total_requests(), before);
    assert_eq!(fx.pieces(&cid)[0].member_id, "a");
}

#[tokio::test]
async fn a_mirror_piece_never_lands_in_the_other_piece_domain() {
    // c sits in d1, the replica's domain
    let fx = Fixture::new(
        "rebalancer-piece-mirror-domain",
        &[("a", "d0"), ("b", "d1"), ("c", "d1")],
    );
    let bytes = b"mirror-bytes";
    let cid = chunk_id(0xbb, 1);
    let chunk = fx.insert_chunk(
        &cid,
        bytes.len() as u64,
        stored_checksum(bytes),
        ChunkEncoding::Raw,
        2,
    );
    fx.seed_piece(
        &chunk,
        0,
        PieceRole::Primary,
        "a",
        bytes,
        PieceState::Present,
    );
    fx.seed_piece(
        &chunk,
        0,
        PieceRole::Replica,
        "b",
        bytes,
        PieceState::Present,
    );
    let primary = fx
        .pieces(&cid)
        .into_iter()
        .find(|row| row.role == PieceRole::Primary)
        .unwrap();
    let request = request_for(&chunk, &primary, "c", bytes.len() as u64);

    let before = fx.fleet.total_requests();
    let ctx = fx.ctx(MoveOptions::default());
    let error = execute_move(&ctx, &request, &throttle(), &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(error, MoveError::ChunkDomainConflict { .. }),
        "{error}"
    );
    assert_eq!(
        fx.fleet.total_requests(),
        before,
        "refused before any member call"
    );
    assert!(fx.pieces(&cid).iter().any(|row| row.member_id == "a"));
}

#[tokio::test]
async fn a_mirror_piece_moves_to_a_free_domain_and_keeps_its_role() {
    let fx = fixture();
    let bytes = b"mirror-move-bytes";
    let cid = chunk_id(0xbb, 2);
    let chunk = fx.insert_chunk(
        &cid,
        bytes.len() as u64,
        stored_checksum(bytes),
        ChunkEncoding::Raw,
        2,
    );
    fx.seed_piece(
        &chunk,
        0,
        PieceRole::Primary,
        "a",
        bytes,
        PieceState::Present,
    );
    fx.seed_piece(
        &chunk,
        0,
        PieceRole::Replica,
        "b",
        bytes,
        PieceState::Present,
    );
    let primary = fx
        .pieces(&cid)
        .into_iter()
        .find(|row| row.role == PieceRole::Primary)
        .unwrap();
    // c is in d2, free for this chunk
    let request = request_for(&chunk, &primary, "c", bytes.len() as u64);

    let ctx = fx.ctx(MoveOptions::default());
    let outcome = execute_move(&ctx, &request, &throttle(), &CancellationToken::new())
        .await
        .unwrap();
    assert!(outcome.source_removed);
    let pieces = fx.pieces(&cid);
    assert_eq!(pieces.len(), 2);
    let moved = pieces.iter().find(|row| row.member_id == "c").unwrap();
    assert_eq!(moved.role, PieceRole::Primary);
    assert!(
        pieces
            .iter()
            .any(|row| row.member_id == "b" && row.role == PieceRole::Replica)
    );
    assert!(fx.member("a").object(&raw_key(&cid)).is_none());
    assert_eq!(
        fx.member("c").object(&raw_key(&cid)).as_deref(),
        Some(&bytes[..])
    );
    assert_eq!(fx.member_bytes("a"), 0);
    assert_eq!(fx.member_bytes("c"), bytes.len() as u64);
}

#[tokio::test]
async fn an_ec_shard_move_checks_domains_and_the_read_quorum() {
    let fx = fixture();
    let content = 12_u64;
    let shard = [1_u8, 2, 3, 4];
    let cid = chunk_id(0xee, 7);
    let chunk = fx.insert_chunk(&cid, content, any_checksum(), ChunkEncoding::Ec42, 1);
    for (index, member) in ["a", "b", "c", "d", "e", "f"].iter().enumerate() {
        fx.seed_piece(
            &chunk,
            u8::try_from(index).unwrap(),
            PieceRole::Shard,
            member,
            &shard,
            PieceState::Present,
        );
    }
    let shard0 = fx
        .pieces(&cid)
        .into_iter()
        .find(|row| row.piece_index == 0)
        .unwrap();
    // c is in d2, shard 2's domain: domain conflict
    let bad_domain = request_for(&chunk, &shard0, "c", 4);
    let ctx = fx.ctx(MoveOptions::default());
    let error = execute_move(&ctx, &bad_domain, &throttle(), &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(error, MoveError::ChunkDomainConflict { .. }),
        "{error}"
    );

    // g is in a free domain d6: the shard moves, with the EC shard size
    let good = request_for(&chunk, &shard0, "g", 4);
    let outcome = execute_move(&ctx, &good, &throttle(), &CancellationToken::new())
        .await
        .unwrap();
    assert!(outcome.source_removed);
    assert_eq!(outcome.bytes, 4);
    let pieces = fx.pieces(&cid);
    assert_eq!(pieces.len(), 6);
    assert!(
        pieces
            .iter()
            .any(|row| row.member_id == "g" && row.piece_index == 0)
    );
    assert!(!pieces.iter().any(|row| row.member_id == "a"));
    assert_eq!(fx.member_bytes("a"), 0);
    assert_eq!(fx.member_bytes("g"), 4);
}

#[tokio::test]
async fn an_ec_shard_does_not_move_when_under_four_other_shards_stay_readable() {
    let fx = fixture();
    let shard = [9_u8, 8, 7, 6];
    let cid = chunk_id(0xee, 8);
    let chunk = fx.insert_chunk(&cid, 12, any_checksum(), ChunkEncoding::Ec42, 1);
    for (index, member) in ["a", "b", "c", "d"].iter().enumerate() {
        fx.seed_piece(
            &chunk,
            u8::try_from(index).unwrap(),
            PieceRole::Shard,
            member,
            &shard,
            PieceState::Present,
        );
    }
    let shard0 = fx
        .pieces(&cid)
        .into_iter()
        .find(|row| row.piece_index == 0)
        .unwrap();
    let request = request_for(&chunk, &shard0, "g", 4);
    let before = fx.fleet.total_requests();
    let ctx = fx.ctx(MoveOptions::default());
    let error = execute_move(&ctx, &request, &throttle(), &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            MoveError::ChunkUnavailableInFlight {
                available: 3,
                needed: 4,
                ..
            }
        ),
        "{error}"
    );
    assert_eq!(fx.fleet.total_requests(), before);
}

#[tokio::test]
async fn a_move_without_destination_fingerprint_is_refused_before_any_call() {
    let fx = fixture();
    let bytes = b"unconditional-dest";
    let cid = chunk_id(0xaa, 11);
    let chunk = fx.insert_chunk(
        &cid,
        bytes.len() as u64,
        stored_checksum(bytes),
        ChunkEncoding::Raw,
        1,
    );
    fx.seed_piece(
        &chunk,
        0,
        PieceRole::Primary,
        "a",
        bytes,
        PieceState::Present,
    );
    let row = fx.pieces(&cid).remove(0);
    let request = request_for(&chunk, &row, "b", bytes.len() as u64);

    // a context with stores but no member facts: the mover will not invent a
    // destination fingerprint, and refuses before calling anybody
    let mut ctx =
        s3drive_rebalancer::MoveCtx::new(std::sync::Arc::clone(&fx.shared), MoveOptions::default());
    let store: std::sync::Arc<dyn s3drive_storage::ObjectStore> = fx.fleet.handle("a");
    ctx = ctx.with_member("a", store);
    let store: std::sync::Arc<dyn s3drive_storage::ObjectStore> = fx.fleet.handle("b");
    ctx = ctx.with_member("b", store);
    let before = fx.fleet.total_requests();
    let error = execute_move(&ctx, &request, &throttle(), &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(error, MoveError::MemberFactsMissing { .. }),
        "{error}"
    );
    assert_eq!(fx.fleet.total_requests(), before);

    // with the facts, the same move runs
    let ctx = fx.ctx(MoveOptions::default());
    let outcome = execute_move(&ctx, &request, &throttle(), &CancellationToken::new())
        .await
        .unwrap();
    assert!(outcome.source_removed);
}

#[tokio::test]
async fn the_operation_budget_refuses_a_second_piece_move() {
    let fx = fixture();
    let bytes = b"budget-bytes";
    let cid1 = chunk_id(0xaa, 12);
    let cid2 = chunk_id(0xaa, 13);
    let c1 = fx.insert_chunk(
        &cid1,
        bytes.len() as u64,
        stored_checksum(bytes),
        ChunkEncoding::Raw,
        1,
    );
    let c2 = fx.insert_chunk(
        &cid2,
        bytes.len() as u64,
        stored_checksum(bytes),
        ChunkEncoding::Raw,
        1,
    );
    fx.seed_piece(&c1, 0, PieceRole::Primary, "a", bytes, PieceState::Present);
    fx.seed_piece(&c2, 0, PieceRole::Primary, "a", bytes, PieceState::Present);
    let r1 = request_for(&c1, &fx.pieces(&cid1).remove(0), "b", bytes.len() as u64);
    let r2 = request_for(&c2, &fx.pieces(&cid2).remove(0), "b", bytes.len() as u64);

    let throttle = Throttle::new(ThrottleConfig::new(2, 16 * 1024 * 1024).with_max_ops(1)).unwrap();
    let tight = throttle;
    let ctx = fx.ctx(MoveOptions::default());
    execute_move(&ctx, &r1, &tight, &CancellationToken::new())
        .await
        .unwrap();
    let error = execute_move(&ctx, &r2, &tight, &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(error, MoveError::Throttle(_)), "{error}");
    assert_eq!(
        fx.pieces(&cid2)[0].member_id,
        "a",
        "the second move never started"
    );
}

#[tokio::test(start_paused = true)]
async fn the_byte_budget_makes_a_move_wait_on_the_virtual_clock() {
    let fx = fixture();
    let bytes = vec![7_u8; 1000];
    let cid = chunk_id(0xaa, 14);
    let chunk = fx.insert_chunk(&cid, 1000, stored_checksum(&bytes), ChunkEncoding::Raw, 1);
    fx.seed_piece(
        &chunk,
        0,
        PieceRole::Primary,
        "a",
        &bytes,
        PieceState::Present,
    );
    let row = fx.pieces(&cid).remove(0);
    let request = request_for(&chunk, &row, "b", 1000);

    // burst 1000 B/s: the read charges 1000 now, the put charges 1000 and has to
    // wait one virtual second
    let throttle = Throttle::new(ThrottleConfig::new(1, 1000).with_burst(1000)).unwrap();
    let ctx = fx.ctx(MoveOptions {
        read_buffer: 1000,
        ..MoveOptions::default()
    });
    let started = tokio::time::Instant::now();
    let outcome = execute_move(&ctx, &request, &throttle, &CancellationToken::new())
        .await
        .unwrap();
    let elapsed = started.elapsed();
    assert!(outcome.source_removed);
    assert!(
        elapsed >= std::time::Duration::from_secs(1),
        "the put should have waited a second on the bucket, elapsed {elapsed:?}"
    );
}

#[tokio::test]
async fn an_offline_source_member_reports_storage_and_changes_nothing() {
    let fx = fixture();
    let bytes = b"offline-source";
    let cid = chunk_id(0xaa, 15);
    let chunk = fx.insert_chunk(
        &cid,
        bytes.len() as u64,
        stored_checksum(bytes),
        ChunkEncoding::Raw,
        1,
    );
    fx.seed_piece(
        &chunk,
        0,
        PieceRole::Primary,
        "a",
        bytes,
        PieceState::Present,
    );
    let row = fx.pieces(&cid).remove(0);
    let request = request_for(&chunk, &row, "b", bytes.len() as u64);
    fx.member("a").set_offline(true);

    let ctx = fx.ctx(MoveOptions::default());
    let error = execute_move(&ctx, &request, &throttle(), &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(error, MoveError::Storage(_)), "{error}");
    assert_eq!(fx.pieces(&cid)[0].member_id, "a");
    assert!(fx.member("b").object(&raw_key(&cid)).is_none());
}

#[tokio::test]
async fn a_source_that_does_not_confirm_conditional_delete_is_refused_before_any_call() {
    let fx = Fixture::with_no_conditional_delete(
        "rebalancer-piece-no-cond-delete",
        &[("a", "d0"), ("b", "d1")],
        "a",
    );
    let bytes = b"piece-bytes-1234";
    let cid = chunk_id(0xaa, 77);
    let chunk = fx.insert_chunk(
        &cid,
        bytes.len() as u64,
        stored_checksum(bytes),
        ChunkEncoding::Raw,
        1,
    );
    fx.seed_piece(
        &chunk,
        0,
        PieceRole::Primary,
        "a",
        bytes,
        PieceState::Present,
    );
    let row = fx.pieces(&cid).remove(0);
    let request = request_for(&chunk, &row, "b", bytes.len() as u64);
    let before = fx.fleet.total_requests();
    let ctx = fx.ctx(MoveOptions::default());
    let error = execute_move(&ctx, &request, &throttle(), &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(
            &error,
            MoveError::Storage(s3drive_storage::StorageError::Provider {
                code: Some(code),
                ..
            }) if code == "ConditionalDeleteUnsupported"
        ),
        "expected a typed ConditionalDeleteUnsupported refusal, got {error:?}"
    );
    assert_eq!(
        fx.fleet.total_requests(),
        before,
        "a source that cannot do a guarded delete must be refused before any member call"
    );
    assert!(
        fx.open_intents().is_empty(),
        "no intent is written for a refused move"
    );
    // the source piece is untouched and still catalogued
    assert_eq!(fx.pieces(&cid).len(), 1);
    assert_eq!(fx.pieces(&cid)[0].member_id, "a");
    let key = raw_key(&cid);
    assert_eq!(fx.member("a").object(&key).as_deref(), Some(&bytes[..]));
    assert!(fx.member("b").object(&key).is_none());
}

#[tokio::test]
async fn a_destination_that_ignores_conditions_is_refused_before_any_call() {
    let fx = Fixture::with_unconditional(
        "rebalancer-piece-unconditional",
        &[("a", "d0"), ("b", "d1")],
        "b",
    );
    let bytes = b"unconditional-dest";
    let cid = chunk_id(0xaa, 16);
    let chunk = fx.insert_chunk(
        &cid,
        bytes.len() as u64,
        stored_checksum(bytes),
        ChunkEncoding::Raw,
        1,
    );
    fx.seed_piece(
        &chunk,
        0,
        PieceRole::Primary,
        "a",
        bytes,
        PieceState::Present,
    );
    let row = fx.pieces(&cid).remove(0);
    let request = request_for(&chunk, &row, "b", bytes.len() as u64);

    let before = fx.fleet.total_requests();
    let ctx = fx.ctx(MoveOptions::default());
    let error = execute_move(&ctx, &request, &throttle(), &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(error, MoveError::DestinationNotGuarded { .. }),
        "{error}"
    );
    assert_eq!(fx.fleet.total_requests(), before);
    assert_eq!(fx.pieces(&cid)[0].member_id, "a");
}
