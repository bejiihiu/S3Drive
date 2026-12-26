//! Behavioural tests for the piece balance plan: evenness by piece bytes,
//! weights, determinism, and every skip reason the chunk rules can produce.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod piece_support;

use piece_support::*;

use s3drive_catalog::pool::{ChunkEncoding, PieceRole, PieceRow, PieceState};
use s3drive_pool::{MemberHealth, MemberId, MemberLifecycle};
use s3drive_rebalancer::RunLimit;
use s3drive_rebalancer::piece::{
    BalancePlan, BalancePolicy, MoveRequest, PieceScan, SkipReason, SkipReason::*, plan_balance,
};

fn plan(
    scan: &PieceScan,
    view: &s3drive_rebalancer::CapacityView,
    policy: &BalancePolicy,
) -> BalancePlan {
    plan_balance(scan, view, policy).unwrap()
}

fn single_raw_scan(chunk_n: u64, size: u64, member: &str, etag: &str) -> PieceScan {
    let id = chunk_id(0xaa, chunk_n);
    let chunk = chunk_row(id, size, ChunkEncoding::Raw, 1);
    let piece = piece_row(&chunk, 0, PieceRole::Primary, member, Some(etag));
    PieceScan::new(vec![chunk], vec![piece])
}

#[test]
fn an_even_pool_produces_an_empty_plan() {
    let scan = single_raw_scan(1, 1000, "a", "\"e1\"");
    let view = view(vec![
        member_view("a", 1, 1000, None),
        member_view("b", 1, 1000, None),
    ]);
    let balance = plan(&scan, &view, &BalancePolicy::default());
    assert!(balance.is_empty());
    assert_eq!(balance.spread_before, 0);
    assert_eq!(balance.spread_after, 0);
    assert!(balance.skipped.is_empty());
}

#[test]
fn an_empty_scan_plans_nothing() {
    let view = view(vec![
        member_view("a", 1, 6000, None),
        member_view("b", 1, 2000, None),
    ]);
    let balance = plan(&PieceScan::default(), &view, &BalancePolicy::default());
    assert!(balance.is_empty());
    assert!(balance.skipped.is_empty());
    assert_eq!(balance.spread_before, 4000);
}

#[test]
fn a_lopsided_pool_moves_pieces_and_reduces_spread() {
    // a holds 6000, b 2000, equal weights -> targets 4000 each; two 1000-byte
    // pieces on a must move to b
    let id1 = chunk_id(0xaa, 1);
    let id2 = chunk_id(0xaa, 2);
    let c1 = chunk_row(id1.clone(), 1000, ChunkEncoding::Raw, 1);
    let c2 = chunk_row(id2.clone(), 1000, ChunkEncoding::Raw, 1);
    let scan = PieceScan::new(
        vec![c1.clone(), c2.clone()],
        vec![
            piece_row(&c1, 0, PieceRole::Primary, "a", Some("\"e1\"")),
            piece_row(&c2, 0, PieceRole::Primary, "a", Some("\"e2\"")),
        ],
    );
    let view = view(vec![
        member_view("a", 1, 6000, Some("d0")),
        member_view("b", 1, 2000, Some("d1")),
    ]);
    let balance = plan(&scan, &view, &BalancePolicy::default());

    assert_eq!(balance.moves.len(), 2);
    assert_eq!(balance.moved_bytes, 2000);
    assert!(balance.spread_after < balance.spread_before);
    let fill: std::collections::HashMap<_, _> = balance
        .projected
        .iter()
        .map(|entry| (entry.member.as_str(), entry.used))
        .collect();
    assert_eq!(fill["a"], 4000);
    assert_eq!(fill["b"], 4000);
    assert_eq!(balance.spread_after, 0);
    for request in &balance.moves {
        assert_eq!(request.from_member, id("a"));
        assert_eq!(request.to_member, id("b"));
        assert_eq!(request.bytes, 1000);
        assert_eq!(request.piece_index, 0);
        let expected_etag = if request.chunk_id == id1 {
            "\"e1\""
        } else {
            "\"e2\""
        };
        assert_eq!(
            request.expected_etag.as_ref().unwrap().as_str(),
            expected_etag
        );
        assert_eq!(request.physical_key, raw_key(&request.chunk_id));
        assert_eq!(request.checksum, c1.checksum);
    }
}

#[test]
fn targets_follow_the_member_weights() {
    // equal used bytes, weights 1:3 -> a must give 2000 to b
    let mut chunks = Vec::new();
    let mut pieces = Vec::new();
    for n in 1..=8 {
        let id = chunk_id(0xaa, n);
        let chunk = chunk_row(id, 1000, ChunkEncoding::Raw, 1);
        let member = if n <= 4 { "a" } else { "b" };
        pieces.push(piece_row(
            &chunk,
            0,
            PieceRole::Primary,
            member,
            Some("\"e\""),
        ));
        chunks.push(chunk);
    }
    let view = view(vec![
        member_view("a", 1, 4000, Some("d0")),
        member_view("b", 3, 4000, Some("d1")),
    ]);
    let balance = plan(
        &PieceScan::new(chunks, pieces),
        &view,
        &BalancePolicy::default(),
    );
    assert_eq!(balance.moves.len(), 2);
    assert!(
        balance
            .moves
            .iter()
            .all(|m| m.from_member == id("a") && m.to_member == id("b"))
    );
    assert_eq!(balance.spread_after, 0);
}

#[test]
fn the_same_inputs_give_the_same_plan_and_reordering_changes_nothing() {
    let id1 = chunk_id(0xaa, 1);
    let id2 = chunk_id(0xaa, 2);
    let id3 = chunk_id(0xaa, 3);
    let c1 = chunk_row(id1, 500, ChunkEncoding::Raw, 1);
    let c2 = chunk_row(id2, 1000, ChunkEncoding::Raw, 1);
    let c3 = chunk_row(id3, 750, ChunkEncoding::Raw, 1);
    let pieces = vec![
        piece_row(&c1, 0, PieceRole::Primary, "a", Some("\"e1\"")),
        piece_row(&c2, 0, PieceRole::Primary, "a", Some("\"e2\"")),
        piece_row(&c3, 0, PieceRole::Primary, "a", Some("\"e3\"")),
    ];
    let view_a = view(vec![
        member_view("a", 1, 6000, Some("d0")),
        member_view("b", 1, 2000, Some("d1")),
        member_view("c", 1, 1000, Some("d2")),
    ]);
    let scan_a = PieceScan::new(vec![c1.clone(), c2.clone(), c3.clone()], pieces.clone());
    let first = plan(&scan_a, &view_a, &BalancePolicy::default());
    let second = plan(&scan_a, &view_a, &BalancePolicy::default());
    assert_eq!(first, second);

    let view_b = view(vec![
        member_view("c", 1, 1000, Some("d2")),
        member_view("a", 1, 6000, Some("d0")),
        member_view("b", 1, 2000, Some("d1")),
    ]);
    let scan_b = PieceScan::new(
        vec![c3, c1, c2],
        vec![
            piece_row(
                &scan_a.chunks[2],
                0,
                PieceRole::Primary,
                "a",
                Some("\"e3\""),
            ),
            piece_row(
                &scan_a.chunks[0],
                0,
                PieceRole::Primary,
                "a",
                Some("\"e1\""),
            ),
            piece_row(
                &scan_a.chunks[1],
                0,
                PieceRole::Primary,
                "a",
                Some("\"e2\""),
            ),
        ],
    );
    let reordered = plan(&scan_b, &view_b, &BalancePolicy::default());
    assert_eq!(first.moves, reordered.moves);
    assert_eq!(first.projected, reordered.projected);
    // smallest piece first
    assert_eq!(first.moves[0].bytes, 500);
}

#[test]
fn a_piece_without_an_etag_is_skipped() {
    let mut scan = single_raw_scan(1, 1000, "a", "\"e1\"");
    scan.pieces[0].member_etag = None;
    let view = view(vec![
        member_view("a", 1, 6000, None),
        member_view("b", 1, 2000, None),
    ]);
    let balance = plan(&scan, &view, &BalancePolicy::default());
    assert!(balance.moves.is_empty());
    assert!(balance.skipped.contains(&SourceEtagMissing {
        chunk: chunk_id(0xaa, 1).to_string(),
        piece_index: 0,
        member: id("a"),
    }));
}

#[test]
fn an_open_intent_leaves_the_chunk_alone() {
    let scan = single_raw_scan(1, 1000, "a", "\"e1\"").with_open_chunk(chunk_id(0xaa, 1));
    let view = view(vec![
        member_view("a", 1, 6000, None),
        member_view("b", 1, 2000, None),
    ]);
    let balance = plan(&scan, &view, &BalancePolicy::default());
    assert!(balance.moves.is_empty());
    assert!(balance.skipped.contains(&IntentOpen {
        chunk: chunk_id(0xaa, 1).to_string(),
    }));
}

#[test]
fn an_offline_source_is_skipped() {
    let mut offline = member_view("a", 1, 6000, None);
    offline.health = MemberHealth::Offline;
    let view = view(vec![offline, member_view("b", 1, 2000, None)]);
    let scan = single_raw_scan(1, 1000, "a", "\"e1\"");
    let balance = plan(&scan, &view, &BalancePolicy::default());
    assert!(balance.moves.is_empty());
    assert!(balance.skipped.contains(&SourceOffline {
        member: id("a"),
        chunk: chunk_id(0xaa, 1).to_string(),
    }));
}

#[test]
fn a_mirror_below_its_copy_count_is_left_to_repair() {
    let id = chunk_id(0xaa, 1);
    let chunk = chunk_row(id.clone(), 1000, ChunkEncoding::Raw, 2);
    let scan = PieceScan::new(
        vec![chunk.clone()],
        vec![piece_row(
            &chunk,
            0,
            PieceRole::Primary,
            "a",
            Some("\"e1\""),
        )],
    );
    let view = view(vec![
        member_view("a", 1, 6000, Some("d0")),
        member_view("b", 1, 2000, Some("d1")),
    ]);
    let balance = plan(&scan, &view, &BalancePolicy::default());
    assert!(balance.moves.is_empty());
    assert!(balance.skipped.contains(&BelowCopyExpectation {
        chunk: id.to_string(),
        present: 1,
        expected: 2,
    }));
}

#[test]
fn a_destination_too_small_or_not_writable_is_named() {
    let scan = single_raw_scan(1, 1000, "a", "\"e1\"");
    let mut small = member_view("b", 1, 2000, None);
    small.max_object_bytes = 500;
    let balance = plan(
        &scan,
        &view(vec![member_view("a", 1, 6000, None), small]),
        &BalancePolicy::default(),
    );
    assert!(balance.skipped.contains(&TooBigForDestination {
        chunk: chunk_id(0xaa, 1).to_string(),
        member: id("b"),
        bytes: 1000,
        available: 500,
    }));

    let mut draining = member_view("b", 1, 2000, None);
    draining.lifecycle = MemberLifecycle::Draining;
    let balance = plan(
        &scan,
        &view(vec![member_view("a", 1, 6000, None), draining]),
        &BalancePolicy::default(),
    );
    assert!(balance.skipped.contains(&DestinationNotWritable {
        chunk: chunk_id(0xaa, 1).to_string(),
        member: id("b"),
    }));
}

#[test]
fn the_operation_and_byte_budgets_cap_the_plan() {
    let id1 = chunk_id(0xaa, 1);
    let id2 = chunk_id(0xaa, 2);
    let c1 = chunk_row(id1.clone(), 1000, ChunkEncoding::Raw, 1);
    let c2 = chunk_row(id2.clone(), 1000, ChunkEncoding::Raw, 1);
    let scan = PieceScan::new(
        vec![c1.clone(), c2.clone()],
        vec![
            piece_row(&c1, 0, PieceRole::Primary, "a", Some("\"e1\"")),
            piece_row(&c2, 0, PieceRole::Primary, "a", Some("\"e2\"")),
        ],
    );
    let view = view(vec![
        member_view("a", 1, 6000, None),
        member_view("b", 1, 2000, None),
    ]);

    let moves_cap = plan(
        &scan,
        &view,
        &BalancePolicy {
            max_moves: 1,
            ..BalancePolicy::default()
        },
    );
    assert_eq!(moves_cap.moves.len(), 1);
    assert!(moves_cap.truncated);
    assert!(moves_cap.skipped.contains(&BudgetExhausted {
        limit: RunLimit::Moves
    }));

    let bytes_cap = plan(
        &scan,
        &view,
        &BalancePolicy {
            max_bytes: 1500,
            ..BalancePolicy::default()
        },
    );
    assert_eq!(bytes_cap.moves.len(), 1);
    assert!(bytes_cap.truncated);
    assert!(bytes_cap.skipped.contains(&BudgetExhausted {
        limit: RunLimit::Bytes
    }));

    let per_member = plan(
        &scan,
        &view,
        &BalancePolicy {
            per_member_bytes: Some(500),
            ..BalancePolicy::default()
        },
    );
    assert!(per_member.moves.is_empty());
    assert!(
        per_member
            .skipped
            .contains(&MemberBudgetExhausted { member: id("a") })
    );
}

#[test]
fn a_dry_run_plans_identically_and_carries_the_flag() {
    let scan = single_raw_scan(1, 1000, "a", "\"e1\"");
    let view = view(vec![
        member_view("a", 1, 6000, None),
        member_view("b", 1, 2000, None),
    ]);
    let real = plan(&scan, &view, &BalancePolicy::default());
    let dry = plan(
        &scan,
        &view,
        &BalancePolicy {
            dry_run: true,
            ..BalancePolicy::default()
        },
    );
    assert_eq!(real.moves, dry.moves);
    assert_eq!(real.projected, dry.projected);
    assert!(!real.dry_run);
    assert!(dry.dry_run);
}

#[test]
fn a_mirror_replica_never_lands_in_the_other_copys_domain() {
    // primary on a (d0), replica on b (d1); c is under target but in d1
    let id = chunk_id(0xaa, 1);
    let chunk = chunk_row(id.clone(), 1000, ChunkEncoding::Raw, 2);
    let scan = PieceScan::new(
        vec![chunk.clone()],
        vec![
            piece_row(&chunk, 0, PieceRole::Primary, "a", Some("\"e1\"")),
            piece_row(&chunk, 0, PieceRole::Replica, "b", Some("\"e2\"")),
        ],
    );
    let view = view(vec![
        member_view("a", 1, 2000, Some("d0")),
        member_view("b", 1, 1000, Some("d1")),
        member_view("c", 1, 0, Some("d1")),
    ]);
    let balance = plan(&scan, &view, &BalancePolicy::default());
    assert!(balance.moves.is_empty());
    assert!(balance.skipped.contains(&ChunkDomainConflict {
        chunk: id.to_string(),
    }));
}

#[test]
fn a_mirror_replica_picks_a_destination_in_a_free_domain() {
    let cid = chunk_id(0xaa, 1);
    let chunk = chunk_row(cid, 1000, ChunkEncoding::Raw, 2);
    let scan = PieceScan::new(
        vec![chunk.clone()],
        vec![
            piece_row(&chunk, 0, PieceRole::Primary, "a", Some("\"e1\"")),
            piece_row(&chunk, 0, PieceRole::Replica, "b", Some("\"e2\"")),
        ],
    );
    // a over, c in the replica's domain d1 and d in a free domain d2
    let cap = view(vec![
        member_view("a", 1, 3000, Some("d0")),
        member_view("b", 1, 1000, Some("d1")),
        member_view("c", 1, 0, Some("d1")),
        member_view("d", 1, 0, Some("d2")),
    ]);
    let balance = plan(&scan, &cap, &BalancePolicy::default());
    assert_eq!(balance.moves.len(), 1);
    assert_eq!(balance.moves[0].from_member, id("a"));
    assert_eq!(balance.moves[0].to_member, id("d"));
}

#[test]
fn ec_shards_move_only_to_a_free_domain_and_use_the_shard_size() {
    let cid = chunk_id(0xee, 1);
    let chunk = chunk_row(cid.clone(), 12, ChunkEncoding::Ec42, 1);
    let mut chunks = vec![chunk.clone()];
    let mut pieces = Vec::new();
    let shard_members = ["a", "b", "c", "d", "e", "f"];
    for (index, member) in shard_members.iter().enumerate() {
        pieces.push(piece_row(
            &chunk,
            u8::try_from(index).unwrap(),
            PieceRole::Shard,
            member,
            Some(&format!("\"s{index}\"")),
        ));
    }
    // one extra raw chunk on a so a is the over-full member
    let extra_id = chunk_id(0xaa, 9);
    let extra = chunk_row(extra_id.clone(), 1000, ChunkEncoding::Raw, 1);
    pieces.push(piece_row(
        &extra,
        0,
        PieceRole::Primary,
        "a",
        Some("\"ex\""),
    ));
    chunks.push(extra);
    let scan = PieceScan::new(chunks, pieces);

    // without a free-domain member: every under member is in an occupied domain
    let view_a = view(vec![
        member_view("a", 1, 1004, Some("d0")),
        member_view("b", 1, 4, Some("d1")),
        member_view("c", 1, 4, Some("d2")),
        member_view("d", 1, 4, Some("d3")),
        member_view("e", 1, 4, Some("d4")),
        member_view("f", 1, 4, Some("d5")),
    ]);
    let blocked = plan(&scan, &view_a, &BalancePolicy::default());
    // the raw chunk still moves; the EC shard is refused by the domain guard
    assert!(blocked.moves.iter().all(|m| m.chunk_id != cid));
    assert!(blocked.skipped.contains(&ChunkDomainConflict {
        chunk: cid.to_string(),
    }));

    // with a seventh member in a free domain d6, the shard can move there, by
    // the EC shard size (`shard_size_for(12) == 4`), not the chunk size
    let view_b = view(vec![
        member_view("a", 1, 1004, Some("d0")),
        member_view("b", 1, 4, Some("d1")),
        member_view("c", 1, 4, Some("d2")),
        member_view("d", 1, 4, Some("d3")),
        member_view("e", 1, 4, Some("d4")),
        member_view("f", 1, 4, Some("d5")),
        member_view("g", 1, 0, Some("d6")),
    ]);
    let allowed = plan(&scan, &view_b, &BalancePolicy::default());
    let shard_move: Vec<&MoveRequest> =
        allowed.moves.iter().filter(|m| m.chunk_id == cid).collect();
    assert!(!shard_move.is_empty());
    for request in shard_move {
        assert_eq!(request.to_member, id("g"));
        assert_eq!(request.bytes, 4);
        assert_eq!(request.piece_index, 0);
    }
}

#[test]
fn an_ec_shard_does_not_move_below_the_read_quorum() {
    // six pieces recorded, but two members are offline: without the moved shard
    // only three other shards stay readable
    let cid = chunk_id(0xee, 2);
    let chunk = chunk_row(cid.clone(), 12, ChunkEncoding::Ec42, 1);
    let mut pieces = Vec::new();
    for (index, member) in ["a", "b", "c", "d", "e", "f"].iter().enumerate() {
        pieces.push(piece_row(
            &chunk,
            u8::try_from(index).unwrap(),
            PieceRole::Shard,
            member,
            Some(&format!("\"s{index}\"")),
        ));
    }
    let scan = PieceScan::new(vec![chunk], pieces);
    let mut offline_e = member_view("e", 1, 4, Some("d4"));
    offline_e.health = MemberHealth::Offline;
    let mut offline_f = member_view("f", 1, 4, Some("d5"));
    offline_f.health = MemberHealth::Offline;
    let cap = view(vec![
        member_view("a", 1, 1004, Some("d0")),
        member_view("b", 1, 4, Some("d1")),
        member_view("c", 1, 4, Some("d2")),
        member_view("d", 1, 4, Some("d3")),
        offline_e,
        offline_f,
        member_view("g", 1, 0, Some("d6")),
    ]);
    let balance = plan(&scan, &cap, &BalancePolicy::default());
    assert!(balance.moves.is_empty());
    assert!(balance.skipped.contains(&ChunkUnavailableInFlight {
        chunk: cid.to_string(),
        available: 3,
        needed: 4,
    }));
}

#[test]
fn missing_piece_rows_are_not_candidates() {
    let id = chunk_id(0xaa, 1);
    let chunk = chunk_row(id, 1000, ChunkEncoding::Raw, 1);
    let mut row: PieceRow = piece_row(&chunk, 0, PieceRole::Primary, "a", Some("\"e\""));
    row.state = PieceState::Missing;
    let scan = PieceScan::new(vec![chunk], vec![row]);
    let view = view(vec![
        member_view("a", 1, 6000, None),
        member_view("b", 1, 2000, None),
    ]);
    let balance = plan(&scan, &view, &BalancePolicy::default());
    assert!(balance.moves.is_empty());
}

#[test]
fn bad_inputs_are_errors_not_skips() {
    let scan = single_raw_scan(1, 1000, "ghost", "\"e1\"");
    let only_a = view(vec![member_view("a", 1, 6000, None)]);
    let error = plan_balance(&scan, &only_a, &BalancePolicy::default()).unwrap_err();
    assert!(matches!(
        error,
        s3drive_rebalancer::RebalanceError::UnknownMember { .. }
    ));

    let duplicate = view(vec![
        member_view("a", 1, 6000, None),
        member_view("a", 1, 2000, None),
    ]);
    let error = plan_balance(&scan, &duplicate, &BalancePolicy::default()).unwrap_err();
    assert!(matches!(
        error,
        s3drive_rebalancer::RebalanceError::DuplicateMember { .. }
    ));

    let chunk = chunk_row(chunk_id(0xaa, 1), 1000, ChunkEncoding::Raw, 1);
    let piece = piece_row(&chunk, 0, PieceRole::Primary, "a", Some("\"e\""));
    let broken = PieceScan::new(Vec::new(), vec![piece]);
    let error = plan_balance(&broken, &only_a, &BalancePolicy::default()).unwrap_err();
    assert!(matches!(
        error,
        s3drive_rebalancer::RebalanceError::UnknownChunk { .. }
    ));

    let mut bad_member = single_raw_scan(1, 1000, "a", "\"e\"");
    bad_member.pieces[0].member_id = "NOT A MEMBER".to_owned();
    let error = plan_balance(&bad_member, &only_a, &BalancePolicy::default()).unwrap_err();
    assert!(matches!(
        error,
        s3drive_rebalancer::RebalanceError::InvalidMember { .. }
    ));
}

#[test]
fn a_member_id_is_not_mistaken_for_a_skip() {
    // sanity: the plan's MoveRequest carries the parsed member ids
    let request = MoveRequest {
        chunk_id: chunk_id(0xaa, 1),
        piece_index: 0,
        from_member: MemberId::new("a").unwrap(),
        to_member: MemberId::new("b").unwrap(),
        bytes: 10,
        checksum: any_checksum(),
        physical_key: raw_key(&chunk_id(0xaa, 1)),
        expected_etag: None,
    };
    assert_eq!(request.from_member.as_str(), "a");
    let reason = SkipReason::WouldNotImprove {
        chunk: "c".to_owned(),
    };
    assert!(matches!(reason, SkipReason::WouldNotImprove { .. }));
}
