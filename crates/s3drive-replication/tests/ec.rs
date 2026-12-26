//! `ec::ec_status`: the six shards of an ec-4-2 chunk through the same reading
//! the piece status uses — present, verified, reachable, missing, readable
//! (>= 4 reachable) and unrecoverable (< 4 present at all).
//!
//! Four of six is the Reed-Solomon quorum: with four shards on answering
//! members the chunk can be read whole (one data shard outright, any four by
//! reconstruction); with three the chunk can never be rebuilt again, even if
//! every silent member comes back.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use s3drive_catalog::pool::{PieceRole, PieceState as S};
use s3drive_pool::MemberHealth;
use s3drive_replication::ec::{EcStatus, ec_status};
use s3drive_replication::pieces::status_of;

use support::*;

#[test]
fn six_live_shards_need_no_repair() {
    let id = chunk_id('c');
    let rows = shards(&id, |_| S::Present);
    let got = ec_status(&rows, &all_healthy());
    assert_eq!(
        got,
        EcStatus {
            present: 6,
            verified: 6,
            reachable: 6,
            missing: [false; 6],
            readable: true,
            unrecoverable: false,
            repair_needed: false,
            degraded: false,
        }
    );
}

#[test]
fn every_count_from_six_down_to_zero_is_pinned() {
    let id = chunk_id('c');
    for alive in 0..=6_u8 {
        let rows: Vec<_> = (0..alive)
            .map(|index| shard(&id, index, member_name(index), S::Present))
            .collect();
        let got = ec_status(&rows, &all_healthy());
        let mut expected_missing = [false; 6];
        for (index, slot) in expected_missing.iter_mut().enumerate() {
            *slot = index as u8 >= alive;
        }
        assert_eq!(got.present, alive, "alive {alive}");
        assert_eq!(got.verified, alive, "alive {alive}");
        assert_eq!(got.reachable, alive, "alive {alive}");
        assert_eq!(got.missing, expected_missing, "alive {alive}");
        assert_eq!(got.readable, alive >= 4, "alive {alive}");
        assert_eq!(got.unrecoverable, alive < 4, "alive {alive}");
        assert_eq!(got.repair_needed, alive < 6, "alive {alive}");
        assert_eq!(got.degraded, alive < 6, "alive {alive}");
    }
}

#[test]
fn three_alive_shards_are_unrecoverable_and_four_are_not() {
    let id = chunk_id('c');
    let three: Vec<_> = (0..3)
        .map(|index| shard(&id, index, member_name(index), S::Present))
        .collect();
    let got = ec_status(&three, &all_healthy());
    assert!(!got.readable);
    assert!(got.unrecoverable);
    assert!(got.repair_needed);

    let four: Vec<_> = (0..4)
        .map(|index| shard(&id, index, member_name(index), S::Present))
        .collect();
    let got = ec_status(&four, &all_healthy());
    assert!(got.readable);
    assert!(!got.unrecoverable);
    assert!(got.repair_needed);
}

#[test]
fn silent_members_make_shards_unreachable_not_missing() {
    let id = chunk_id('c');
    let rows = shards(&id, |_| S::Present);
    let silent = health(&[
        ("d0", MemberHealth::Offline),
        ("d1", MemberHealth::Offline),
        ("d2", MemberHealth::Healthy),
        ("d3", MemberHealth::Healthy),
        ("d4", MemberHealth::Healthy),
        ("d5", MemberHealth::Healthy),
    ]);
    let got = ec_status(&rows, &silent);
    assert_eq!(got.present, 6);
    assert_eq!(got.verified, 4);
    assert_eq!(got.reachable, 4);
    assert_eq!(got.missing, [false; 6], "offline is not lost");
    assert!(got.readable, "four reachable shards are enough");
    assert!(!got.unrecoverable);
    assert!(
        !got.repair_needed,
        "nothing to rebuild, just wait for members"
    );
    assert!(got.degraded);
}

#[test]
fn four_present_shards_with_one_silent_are_not_readable_right_now() {
    let id = chunk_id('c');
    let rows: Vec<_> = (0..4)
        .map(|index| shard(&id, index, member_name(index), S::Present))
        .collect();
    let silent = health(&[
        ("d0", MemberHealth::Offline),
        ("d1", MemberHealth::Healthy),
        ("d2", MemberHealth::Healthy),
        ("d3", MemberHealth::Healthy),
    ]);
    let got = ec_status(&rows, &silent);
    assert_eq!(got.present, 4);
    assert_eq!(got.verified, 3);
    assert_eq!(got.reachable, 3);
    assert_eq!(got.missing, [false, false, false, false, true, true]);
    assert!(!got.readable, "only three shards answer");
    assert!(
        !got.unrecoverable,
        "four shards still hold bytes, the silent one may come back"
    );
    assert!(got.degraded);
}

#[test]
fn unverified_and_stale_shards_ask_for_repair_without_being_missing() {
    let id = chunk_id('c');
    let mut rows = shards(&id, |_| S::Present);
    rows[0] = shard(&id, 0, "d0", S::Unverified);
    let got = ec_status(&rows, &all_healthy());
    assert_eq!(got.present, 6);
    assert_eq!(got.verified, 5);
    assert_eq!(got.reachable, 6);
    assert_eq!(got.missing, [false; 6]);
    assert!(got.repair_needed);
    assert!(got.degraded);
    assert!(got.readable);

    rows[0] = shard(&id, 0, "d4", S::Stale);
    let got = ec_status(&rows, &all_healthy());
    assert_eq!(got.present, 6);
    assert_eq!(got.verified, 5);
    assert!(got.repair_needed);
    assert!(got.degraded);
    assert!(got.readable);
}

#[test]
fn a_shard_with_a_missing_row_is_flagged_at_its_own_index() {
    let id = chunk_id('c');
    let rows = [
        shard(&id, 0, "d0", S::Present),
        shard(&id, 1, "d1", S::Present),
        shard(&id, 2, "d2", S::Missing),
        shard(&id, 4, "d4", S::Present),
        shard(&id, 5, "d5", S::Present),
    ];
    let got = ec_status(&rows, &all_healthy());
    assert_eq!(got.present, 4);
    assert_eq!(
        got.missing,
        [false, false, true, true, false, false],
        "shard 2 answered 404 and shard 3 never landed"
    );
    assert!(got.readable);
    assert!(!got.unrecoverable);
    assert!(got.repair_needed);
}

#[test]
fn health_states_other_than_offline_still_answer_reads() {
    let id = chunk_id('c');
    let rows = shards(&id, |_| S::Present);
    for (member_health, answers) in [
        (MemberHealth::Healthy, true),
        (MemberHealth::Degraded, true),
        (MemberHealth::Offline, false),
        (MemberHealth::ReadOnly, true),
        (MemberHealth::Full, true),
    ] {
        let map = health(&[
            ("d0", member_health),
            ("d1", MemberHealth::Healthy),
            ("d2", MemberHealth::Healthy),
            ("d3", MemberHealth::Healthy),
            ("d4", MemberHealth::Healthy),
            ("d5", MemberHealth::Healthy),
        ]);
        let got = ec_status(&rows, &map);
        assert_eq!(
            got.reachable,
            if answers { 6 } else { 5 },
            "{member_health}"
        );
        assert_eq!(got.verified, if answers { 6 } else { 5 }, "{member_health}");
        assert_eq!(got.present, 6, "{member_health}");
        assert!(got.readable, "{member_health}");
        assert!(!got.repair_needed, "{member_health}");
        assert_eq!(got.degraded, !answers, "{member_health}");
    }
}

#[test]
fn an_unobserved_member_is_a_silent_one() {
    let id = chunk_id('c');
    let rows = shards(&id, |_| S::Present);
    let map = health(&[
        ("d1", MemberHealth::Healthy),
        ("d2", MemberHealth::Healthy),
        ("d3", MemberHealth::Healthy),
        ("d4", MemberHealth::Healthy),
        ("d5", MemberHealth::Healthy),
    ]);
    let got = ec_status(&rows, &map);
    assert_eq!(got.present, 6);
    assert_eq!(got.verified, 5);
    assert_eq!(got.reachable, 5);
    assert!(got.readable);
    assert!(!got.repair_needed, "d0 is silent, not lost");
    assert!(got.degraded);
}

#[test]
fn non_shard_rows_are_ignored_by_ec_status() {
    let id = chunk_id('c');
    let raw_row = primary(&id, "d0", S::Present);
    let got = ec_status(&[raw_row], &all_healthy());
    assert_eq!(got.present, 0);
    assert_eq!(got.missing, [true; 6]);
    assert!(!got.readable);
    assert!(got.unrecoverable);
    assert!(got.repair_needed);
}

#[test]
fn a_duplicate_shard_row_is_one_shard_and_the_stronger_row_wins() {
    let id = chunk_id('c');
    let mut rows = shards(&id, |_| S::Present);
    rows[2] = shard(&id, 2, "d2", S::Stale);
    rows.push(shard(&id, 2, "d5", S::Present));
    let got = ec_status(&rows, &all_healthy());
    assert_eq!(got.present, 6);
    assert_eq!(got.verified, 6);
    assert!(!got.repair_needed);
    assert!(!got.degraded);
}

#[test]
fn a_strong_present_row_on_a_silent_member_beats_an_unverified_answer() {
    let id = chunk_id('c');
    let mut rows = shards(&id, |_| S::Present);
    // corrupt catalog: shard 1 claimed on d1 (unverified) and on x5 (present)
    rows[1] = shard(&id, 1, "d1", S::Unverified);
    rows.push(shard(&id, 1, "x5", S::Present));
    let mut map = all_healthy();
    map.set(
        &s3drive_pool::MemberId::new("x5").unwrap(),
        MemberHealth::Healthy,
    );
    let got = ec_status(&rows, &map);
    assert_eq!(got.verified, 6, "the verified row represents shard 1");
    assert!(!got.repair_needed);

    // now the verified row's member is silent: the shard is trusted but unreachable
    map.set(
        &s3drive_pool::MemberId::new("x5").unwrap(),
        MemberHealth::Offline,
    );
    let got = ec_status(&rows, &map);
    assert_eq!(got.present, 6);
    assert_eq!(got.reachable, 5);
    assert_eq!(got.verified, 5);
    assert!(
        !got.repair_needed,
        "a verified shard out of sight is not lost"
    );
    assert!(got.degraded);
}

#[test]
fn the_order_of_rows_does_not_change_the_verdict() {
    let id = chunk_id('c');
    let mut rows = shards(&id, |index| match index {
        0 => S::Present,
        1 => S::Unverified,
        2 => S::Stale,
        3 => S::Missing,
        4 => S::Present,
        _ => S::Present,
    });
    let map = health(&[
        ("d0", MemberHealth::Healthy),
        ("d1", MemberHealth::Degraded),
        ("d2", MemberHealth::Healthy),
        ("d3", MemberHealth::Offline),
        ("d4", MemberHealth::ReadOnly),
        ("d5", MemberHealth::Full),
    ]);
    let reference = ec_status(&rows, &map);
    rows.reverse();
    assert_eq!(ec_status(&rows, &map), reference);
    rows.swap(0, 3);
    assert_eq!(ec_status(&rows, &map), reference);
}

#[test]
fn ec_status_and_piece_status_agree_on_the_shared_numbers() {
    let id = chunk_id('c');
    let chunk_row = ec(&id, 16 * MIB);
    let mut rows = shards(&id, |_| S::Present);
    rows[2] = shard(&id, 2, "d2", S::Unverified);
    let map = health(&[
        ("d0", MemberHealth::Healthy),
        ("d1", MemberHealth::Healthy),
        ("d2", MemberHealth::Healthy),
        ("d3", MemberHealth::Healthy),
        ("d4", MemberHealth::Offline),
        ("d5", MemberHealth::Healthy),
    ]);
    let ec = ec_status(&rows, &map);
    let ps = status_of(&chunk_row, &rows, &map);
    assert_eq!(ps.pieces_expected, 6);
    assert_eq!(ps.pieces_present, ec.present);
    assert_eq!(ps.pieces_verified, ec.verified);
    assert_eq!(ps.pieces_unreachable, ec.present - ec.reachable);
    assert_eq!(
        ps.pieces_missing,
        ec.missing.iter().filter(|&&flag| flag).count() as u8
    );
    assert_eq!(ps.readable, ec.readable);
    assert_eq!(ps.unrecoverable, ec.unrecoverable);
    assert_eq!(ps.degraded, ec.degraded);
}

#[test]
fn an_empty_shard_list_has_all_six_missing() {
    let got = ec_status(&[], &all_healthy());
    assert_eq!(got.present, 0);
    assert_eq!(got.missing, [true; 6]);
    assert!(!got.readable);
    assert!(got.unrecoverable);
    assert!(got.repair_needed);
    assert!(got.degraded);
}

#[test]
fn a_piece_row_with_the_primary_role_is_not_a_shard() {
    let id = chunk_id('c');
    let rows: Vec<_> = (0..6)
        .map(|index| s3drive_catalog::pool::PieceRow {
            role: PieceRole::Primary,
            piece_index: 0,
            ..shard(&id, index, member_name(index), S::Present)
        })
        .collect();
    let got = ec_status(&rows, &all_healthy());
    assert_eq!(got.present, 0);
    assert!(got.unrecoverable);
}
