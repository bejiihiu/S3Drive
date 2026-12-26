//! Draining one member: pieces move off it as the plan allows, budgets bound the
//! run, and a member still holding a piece row is never told to detach.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod piece_support;

use piece_support::*;

use s3drive_catalog::pool::{ChunkEncoding, PieceRole, PieceState};
use s3drive_pool::MemberLifecycle;
use s3drive_rebalancer::piece::{
    DrainPlan, PieceDrainOptions, PieceScan, SkipReason, drain_step, plan_drain,
};
use s3drive_rebalancer::{BalancePolicy, DrainNext, MoveOptions, Throttle, ThrottleConfig};
use tokio_util::sync::CancellationToken;

fn throttle() -> Throttle {
    Throttle::new(ThrottleConfig::new(2, 16 * 1024 * 1024)).unwrap()
}

#[tokio::test]
async fn draining_a_member_moves_its_pieces_and_then_allows_detach() {
    let fx = Fixture::new("rebalancer-piece-drain-empty", &[("a", "d0"), ("b", "d1")]);
    let bytes = b"drain-me-bytes";
    let id1 = chunk_id(0xaa, 1);
    let id2 = chunk_id(0xaa, 2);
    let c1 = fx.insert_chunk(
        &id1,
        bytes.len() as u64,
        stored_checksum(bytes),
        ChunkEncoding::Raw,
        1,
    );
    let c2 = fx.insert_chunk(
        &id2,
        bytes.len() as u64,
        stored_checksum(bytes),
        ChunkEncoding::Raw,
        1,
    );
    fx.seed_piece(&c1, 0, PieceRole::Primary, "a", bytes, PieceState::Present);
    fx.seed_piece(&c2, 0, PieceRole::Primary, "a", bytes, PieceState::Present);

    let view = fx.view(&[("a", 1, bytes.len() as u64 * 2), ("b", 1, 0)]);
    let options = PieceDrainOptions {
        member: id("a"),
        lifecycle: MemberLifecycle::Verifying,
        verification_clean: true,
        policy: BalancePolicy::default(),
    };
    let ctx = fx.ctx(MoveOptions::default());
    let progress = drain_step(
        &ctx,
        &view,
        &options,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();

    assert_eq!(
        progress.moved_pieces, 2,
        "failed: {:?}, skipped: {:?}",
        progress.failed, progress.skipped
    );
    assert_eq!(progress.moved_bytes, bytes.len() as u64 * 2);
    assert_eq!(progress.remaining_pieces, 0);
    assert_eq!(progress.remaining_bytes, 0);
    assert!(progress.next == DrainNext::Detach, "{:?}", progress.next);
    assert!(progress.can_detach);
    assert!(!progress.truncated);
    assert!(progress.failed.is_empty());

    assert!(fx.pieces(&id1).iter().all(|row| row.member_id == "b"));
    assert!(fx.pieces(&id2).iter().all(|row| row.member_id == "b"));
    assert_eq!(fx.member_bytes("a"), 0);
    assert_eq!(fx.member_bytes("b"), bytes.len() as u64 * 2);
    assert!(fx.member("a").object(&raw_key(&id1)).is_none());
    assert!(fx.member("b").object(&raw_key(&id1)).is_some());
}

#[tokio::test]
async fn a_member_with_a_live_piece_never_detaches_even_when_verified() {
    let fx = Fixture::new("rebalancer-piece-drain-live", &[("a", "d0"), ("b", "d1")]);
    let bytes = b"still-here";
    let id1 = chunk_id(0xaa, 1);
    let id2 = chunk_id(0xaa, 2);
    let c1 = fx.insert_chunk(
        &id1,
        bytes.len() as u64,
        stored_checksum(bytes),
        ChunkEncoding::Raw,
        1,
    );
    let c2 = fx.insert_chunk(
        &id2,
        bytes.len() as u64,
        stored_checksum(bytes),
        ChunkEncoding::Raw,
        1,
    );
    fx.seed_piece(&c1, 0, PieceRole::Primary, "a", bytes, PieceState::Present);
    fx.seed_piece(&c2, 0, PieceRole::Primary, "a", bytes, PieceState::Present);

    let view = fx.view(&[("a", 1, bytes.len() as u64 * 2), ("b", 1, 0)]);
    let options = PieceDrainOptions {
        member: id("a"),
        lifecycle: MemberLifecycle::Verifying,
        verification_clean: true,
        policy: BalancePolicy {
            max_moves: 1,
            ..BalancePolicy::default()
        },
    };
    let ctx = fx.ctx(MoveOptions::default());
    let progress = drain_step(
        &ctx,
        &view,
        &options,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();

    assert_eq!(progress.moved_pieces, 1);
    assert_eq!(progress.remaining_pieces, 1);
    assert!(progress.truncated);
    assert!(
        !progress.can_detach,
        "one piece row still lives on the member"
    );
    assert_eq!(progress.next, DrainNext::ResumeMigration);
    let _ = progress.next.target().unwrap();
    assert!(
        options
            .lifecycle
            .advance(progress.next.target().unwrap())
            .is_ok()
    );
    assert!(
        progress
            .skipped
            .iter()
            .any(|reason| matches!(reason, SkipReason::BudgetExhausted { .. }))
    );
}

#[test]
fn plan_drain_respects_the_domain_guard_and_other_skips() {
    let fx = Fixture::new(
        "rebalancer-piece-drain-plan",
        &[("a", "d0"), ("b", "d1"), ("c", "d1"), ("d", "d2")],
    );
    let bytes = b"mirror-drain";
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
    let scan = PieceScan::new(vec![chunk], fx.pieces(&cid));
    let view = fx.view(&[("a", 1, 1000), ("b", 1, 1000), ("c", 1, 0), ("d", 1, 0)]);

    // c is in the replica's domain d1; d is in a free domain d2 -> d is chosen
    let plan = plan_drain(&scan, &view, &id("a"), &BalancePolicy::default()).unwrap();
    assert_eq!(plan.moves.len(), 1);
    assert_eq!(plan.moves[0].to_member, id("d"));

    // drop d: every remaining destination is domain-conflicted
    let narrow = fx.view(&[("a", 1, 1000), ("b", 1, 1000), ("c", 1, 0)]);
    let blocked = plan_drain(&scan, &narrow, &id("a"), &BalancePolicy::default()).unwrap();
    assert!(blocked.moves.is_empty());
    assert!(blocked.skipped.contains(&SkipReason::ChunkDomainConflict {
        chunk: cid.to_string(),
    }));
}

#[tokio::test]
async fn an_etagless_piece_is_skipped_and_blocks_detach() {
    let fx = Fixture::new("rebalancer-piece-drain-etag", &[("a", "d0"), ("b", "d1")]);
    let bytes = b"no-etag";
    let cid = chunk_id(0xaa, 7);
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

    let view = fx.view(&[("a", 1, bytes.len() as u64), ("b", 1, 0)]);
    let options = PieceDrainOptions {
        member: id("a"),
        lifecycle: MemberLifecycle::Verifying,
        verification_clean: true,
        policy: BalancePolicy::default(),
    };
    let ctx = fx.ctx(MoveOptions::default());
    let progress = drain_step(
        &ctx,
        &view,
        &options,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(progress.moved_pieces, 0);
    assert_eq!(progress.remaining_pieces, 1);
    assert!(!progress.can_detach);
    assert!(progress.skipped.contains(&SkipReason::SourceEtagMissing {
        chunk: cid.to_string(),
        piece_index: 0,
        member: id("a"),
    }));
}

#[tokio::test]
async fn a_dry_run_plans_but_moves_nothing() {
    let fx = Fixture::new("rebalancer-piece-drain-dry", &[("a", "d0"), ("b", "d1")]);
    let bytes = b"dry-run-piece";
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

    let view = fx.view(&[("a", 1, bytes.len() as u64), ("b", 1, 0)]);
    let options = PieceDrainOptions {
        member: id("a"),
        lifecycle: MemberLifecycle::Verifying,
        verification_clean: true,
        policy: BalancePolicy {
            dry_run: true,
            ..BalancePolicy::default()
        },
    };
    let ctx = fx.ctx(MoveOptions::default());
    let progress = drain_step(
        &ctx,
        &view,
        &options,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(progress.planned_pieces, 1);
    assert_eq!(progress.planned_bytes, bytes.len() as u64);
    assert_eq!(progress.moved_pieces, 0);
    assert_eq!(progress.remaining_pieces, 1);
    assert!(!progress.can_detach);
    assert_eq!(fx.pieces(&cid)[0].member_id, "a");
}

#[tokio::test]
async fn a_lone_member_has_nowhere_to_drain_to() {
    let fx = Fixture::new("rebalancer-piece-drain-lone", &[("a", "d0")]);
    let bytes = b"lone-piece";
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
    let view = fx.view(&[("a", 1, bytes.len() as u64)]);
    let options = PieceDrainOptions {
        member: id("a"),
        lifecycle: MemberLifecycle::Migrating,
        verification_clean: false,
        policy: BalancePolicy::default(),
    };
    let ctx = fx.ctx(MoveOptions::default());
    let progress = drain_step(
        &ctx,
        &view,
        &options,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(progress.remaining_pieces, 1);
    assert_eq!(
        progress.next,
        DrainNext::KeepMoving {
            objects: 1,
            bytes: bytes.len() as u64
        }
    );
    assert!(progress.skipped.contains(&SkipReason::NoDestination {
        chunk: cid.to_string(),
    }));
}

#[test]
fn drain_plan_moves_smallest_first_and_respects_byte_budget() {
    let fx = Fixture::new("rebalancer-piece-drain-budget", &[("a", "d0"), ("b", "d1")]);
    let s1 = b"small";
    let s2 = b"a much larger piece";
    let id1 = chunk_id(0xaa, 11);
    let id2 = chunk_id(0xaa, 12);
    let c1 = fx.insert_chunk(
        &id1,
        s1.len() as u64,
        stored_checksum(s1),
        ChunkEncoding::Raw,
        1,
    );
    let c2 = fx.insert_chunk(
        &id2,
        s2.len() as u64,
        stored_checksum(s2),
        ChunkEncoding::Raw,
        1,
    );
    fx.seed_piece(&c1, 0, PieceRole::Primary, "a", s1, PieceState::Present);
    fx.seed_piece(&c2, 0, PieceRole::Primary, "a", s2, PieceState::Present);
    let scan = PieceScan::new(
        vec![c2, c1],
        fx.pieces(&id1).into_iter().chain(fx.pieces(&id2)).collect(),
    );
    let view = fx.view(&[("a", 1, (s1.len() + s2.len()) as u64), ("b", 1, 0)]);
    let plan: DrainPlan = plan_drain(
        &scan,
        &view,
        &id("a"),
        &BalancePolicy {
            max_bytes: 20,
            ..BalancePolicy::default()
        },
    )
    .unwrap();
    assert_eq!(plan.moves.len(), 1);
    assert_eq!(plan.moves[0].bytes, s1.len() as u64);
    assert!(plan.truncated);
    assert!(plan.skipped.contains(&SkipReason::BudgetExhausted {
        limit: s3drive_rebalancer::RunLimit::Bytes,
    }));
}
