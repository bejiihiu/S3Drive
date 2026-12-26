//! `pieces::status_of`: what a chunk's piece rows add up to, against the count
//! its write promised and the health the caller observed.
//!
//! The point of every case below is the same distinction the whole crate turns
//! on: a piece on a silent member is *unreachable*, not *missing*; a piece the
//! member never verified is `present` but not `verified`; and a chunk is
//! readable when enough reachable pieces remain, not only when the count is
//! right.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use s3drive_catalog::pool::{PieceRole, PieceState as S};
use s3drive_pool::MemberHealth;
use s3drive_replication::MemberHealthMap;
use s3drive_replication::pieces::{PieceStatus, status_of};

use support::*;

fn status(
    chunk: &s3drive_catalog::pool::ChunkRow,
    pieces: &[s3drive_catalog::pool::PieceRow],
    health: &MemberHealthMap,
) -> PieceStatus {
    status_of(chunk, pieces, health)
}

#[test]
fn a_present_single_copy_is_whole() {
    let id = chunk_id('a');
    let c = single(&id, 4096);
    let pieces = [primary(&id, "d0", S::Present)];
    let got = status(&c, &pieces, &all_healthy());
    assert_eq!(
        got,
        PieceStatus {
            pieces_expected: 1,
            pieces_present: 1,
            pieces_verified: 1,
            pieces_unreachable: 0,
            pieces_missing: 0,
            pieces_unverified: 0,
            pieces_stale: 0,
            degraded: false,
            readable: true,
            unrecoverable: false,
        }
    );
    assert!(got.is_satisfied());
}

#[test]
fn a_lost_single_copy_is_unrecoverable() {
    let id = chunk_id('a');
    let c = single(&id, 4096);
    for pieces in [
        vec![primary(&id, "d0", S::Missing)],
        vec![],
        vec![
            primary(&id, "d0", S::Missing),
            replica(&id, "d1", S::Missing),
        ],
    ] {
        let got = status(&c, &pieces, &all_healthy());
        assert_eq!(got.pieces_present, 0, "{pieces:?}");
        assert_eq!(got.pieces_missing, 1, "{pieces:?}");
        assert!(got.degraded, "{pieces:?}");
        assert!(!got.readable, "{pieces:?}");
        assert!(got.unrecoverable, "{pieces:?}");
    }
}

#[test]
fn an_unverified_copy_is_present_but_not_verified() {
    let id = chunk_id('a');
    let c = single(&id, 4096);
    let pieces = [primary(&id, "d0", S::Unverified)];
    let got = status(&c, &pieces, &all_healthy());
    assert_eq!(got.pieces_present, 1);
    assert_eq!(got.pieces_verified, 0);
    assert_eq!(got.pieces_unverified, 1);
    assert_eq!(got.pieces_stale, 0);
    assert_eq!(got.pieces_missing, 0);
    assert!(got.degraded, "an unverified copy is not a promise kept");
    assert!(got.readable, "a read may still try it and verify the bytes");
    assert!(!got.unrecoverable);
}

#[test]
fn a_stale_copy_is_counted_as_stale_and_degrades() {
    let id = chunk_id('a');
    let c = single(&id, 4096);
    let pieces = [primary(&id, "d0", S::Stale)];
    let got = status(&c, &pieces, &all_healthy());
    assert_eq!(got.pieces_present, 1);
    assert_eq!(got.pieces_verified, 0);
    assert_eq!(got.pieces_stale, 1);
    assert_eq!(got.pieces_unverified, 0);
    assert!(got.degraded);
    assert!(got.readable);
    assert!(!got.unrecoverable);
}

#[test]
fn a_present_copy_on_a_silent_member_is_unreachable_not_missing() {
    let id = chunk_id('a');
    let c = single(&id, 4096);
    let pieces = [primary(&id, "d0", S::Present)];
    let got = status(&c, &pieces, &health(&[("d0", MemberHealth::Offline)]));
    assert_eq!(got.pieces_present, 1, "the bytes are very probably there");
    assert_eq!(got.pieces_verified, 0);
    assert_eq!(got.pieces_unreachable, 1);
    assert_eq!(got.pieces_missing, 0);
    assert!(got.degraded);
    assert!(!got.readable);
    assert!(!got.unrecoverable, "offline is not gone");
}

#[test]
fn an_observed_health_member_matrix_is_read_from_what_answers() {
    let id = chunk_id('a');
    let c = single(&id, 4096);
    let pieces = [primary(&id, "d0", S::Present)];
    for (member_health, answers) in [
        (MemberHealth::Healthy, true),
        (MemberHealth::Degraded, true),
        (MemberHealth::Offline, false),
        (MemberHealth::ReadOnly, true),
        (MemberHealth::Full, true),
    ] {
        let got = status(&c, &pieces, &health(&[("d0", member_health)]));
        assert_eq!(got.pieces_present, 1, "{member_health}");
        assert_eq!(got.pieces_verified, u8::from(answers), "{member_health}");
        assert_eq!(
            got.pieces_unreachable,
            u8::from(!answers),
            "{member_health}"
        );
        assert_eq!(got.readable, answers, "{member_health}");
        assert_eq!(got.degraded, !answers, "{member_health}");
    }
}

#[test]
fn a_member_nobody_observed_is_not_assumed_to_answer() {
    let id = chunk_id('a');
    let c = single(&id, 4096);
    let pieces = [primary(&id, "d0", S::Present)];
    let got = status(&c, &pieces, &MemberHealthMap::new());
    assert_eq!(got.pieces_present, 1);
    assert_eq!(got.pieces_verified, 0);
    assert_eq!(got.pieces_unreachable, 1);
    assert!(!got.readable);
    assert!(got.degraded);
}

#[test]
fn mirror_with_both_copies_present_is_whole() {
    let id = chunk_id('b');
    let c = mirror(&id, 4096);
    let pieces = [
        primary(&id, "d0", S::Present),
        replica(&id, "d1", S::Present),
    ];
    let got = status(&c, &pieces, &all_healthy());
    assert_eq!(got.pieces_expected, 2);
    assert_eq!(got.pieces_present, 2);
    assert_eq!(got.pieces_verified, 2);
    assert_eq!(got.pieces_missing, 0);
    assert!(!got.degraded);
    assert!(got.readable);
    assert!(!got.unrecoverable);
}

#[test]
fn mirror_with_one_lost_copy_is_degraded_but_still_readable() {
    let id = chunk_id('b');
    let c = mirror(&id, 4096);
    for lost in [S::Missing, S::Present] {
        let pieces = if lost == S::Present {
            vec![primary(&id, "d0", S::Present)]
        } else {
            vec![
                primary(&id, "d0", S::Present),
                replica(&id, "d1", S::Missing),
            ]
        };
        let got = status(&c, &pieces, &all_healthy());
        assert_eq!(got.pieces_expected, 2);
        assert_eq!(got.pieces_present, 1);
        assert_eq!(got.pieces_verified, 1);
        assert_eq!(got.pieces_missing, 1);
        assert_eq!(got.pieces_unreachable, 0);
        assert!(got.degraded);
        assert!(got.readable);
        assert!(!got.unrecoverable);
    }
}

#[test]
fn mirror_copy_states_add_up() {
    let id = chunk_id('b');
    let c = mirror(&id, 4096);
    let cases = [
        (
            vec![
                primary(&id, "d0", S::Present),
                replica(&id, "d1", S::Unverified),
            ],
            (2, 1, 0, 0, 1, 0),
        ),
        (
            vec![primary(&id, "d0", S::Present), replica(&id, "d1", S::Stale)],
            (2, 1, 0, 0, 0, 1),
        ),
        (
            vec![
                primary(&id, "d0", S::Unverified),
                replica(&id, "d1", S::Unverified),
            ],
            (2, 0, 0, 0, 2, 0),
        ),
        (
            vec![primary(&id, "d0", S::Stale), replica(&id, "d1", S::Missing)],
            (1, 0, 0, 1, 0, 1),
        ),
        (
            vec![
                primary(&id, "d0", S::Missing),
                replica(&id, "d1", S::Missing),
            ],
            (0, 0, 0, 2, 0, 0),
        ),
    ];
    for (pieces, (present, verified, unreachable, missing, unverified, stale)) in cases {
        let got = status(&c, &pieces, &all_healthy());
        let label = format!("{pieces:?}");
        assert_eq!(got.pieces_present, present, "{label}");
        assert_eq!(got.pieces_verified, verified, "{label}");
        assert_eq!(got.pieces_unreachable, unreachable, "{label}");
        assert_eq!(got.pieces_missing, missing, "{label}");
        assert_eq!(got.pieces_unverified, unverified, "{label}");
        assert_eq!(got.pieces_stale, stale, "{label}");
        assert!(got.degraded, "{label}");
        assert_eq!(got.readable, present > 0, "{label}");
        assert_eq!(got.unrecoverable, present == 0, "{label}");
    }
}

#[test]
fn mirror_with_every_copy_silent_is_unreadable_but_not_gone() {
    let id = chunk_id('b');
    let c = mirror(&id, 4096);
    let pieces = [
        primary(&id, "d0", S::Present),
        replica(&id, "d1", S::Present),
    ];
    let silent = health(&[("d0", MemberHealth::Offline), ("d1", MemberHealth::Offline)]);
    let got = status(&c, &pieces, &silent);
    assert_eq!(got.pieces_present, 2);
    assert_eq!(got.pieces_verified, 0);
    assert_eq!(got.pieces_unreachable, 2);
    assert_eq!(got.pieces_missing, 0);
    assert!(got.degraded);
    assert!(!got.readable);
    assert!(!got.unrecoverable);
}

#[test]
fn ec_chunk_status_matches_the_shard_model() {
    let id = chunk_id('c');
    let c = ec(&id, 16 * MIB);
    let pieces = shards(&id, |_| S::Present);
    let got = status(&c, &pieces, &all_healthy());
    assert_eq!(got.pieces_expected, 6);
    assert_eq!(got.pieces_present, 6);
    assert_eq!(got.pieces_verified, 6);
    assert_eq!(got.pieces_unreachable, 0);
    assert_eq!(got.pieces_missing, 0);
    assert!(!got.degraded);
    assert!(got.readable);
    assert!(!got.unrecoverable);
}

#[test]
fn ec_four_alive_shards_are_readable_and_three_are_gone() {
    let id = chunk_id('c');
    let c = ec(&id, 16 * MIB);
    for alive in 0..=6_u8 {
        let pieces: Vec<_> = (0..alive)
            .map(|index| shard(&id, index, member_name(index), S::Present))
            .collect();
        let got = status(&c, &pieces, &all_healthy());
        assert_eq!(got.pieces_present, alive, "alive {alive}");
        assert_eq!(got.pieces_missing, 6 - alive, "alive {alive}");
        assert_eq!(got.readable, alive >= 4, "alive {alive}");
        assert_eq!(got.unrecoverable, alive < 4, "alive {alive}");
        assert_eq!(got.degraded, alive < 6, "alive {alive}");
    }
}

#[test]
fn ec_shards_on_silent_members_leave_the_rest_readable() {
    let id = chunk_id('c');
    let c = ec(&id, 16 * MIB);
    let pieces = shards(&id, |_| S::Present);
    // two members offline: four shards still answer, which is exactly K
    let some_silent = health(&[
        ("d0", MemberHealth::Offline),
        ("d1", MemberHealth::Offline),
        ("d2", MemberHealth::Healthy),
        ("d3", MemberHealth::Healthy),
        ("d4", MemberHealth::Healthy),
        ("d5", MemberHealth::Healthy),
    ]);
    let got = status(&c, &pieces, &some_silent);
    assert_eq!(got.pieces_present, 6);
    assert_eq!(got.pieces_verified, 4);
    assert_eq!(got.pieces_unreachable, 2);
    assert!(got.readable);
    assert!(!got.unrecoverable);
    assert!(got.degraded);

    // three offline: only three answer, below K, yet four shards still hold bytes
    let three_silent = health(&[
        ("d0", MemberHealth::Offline),
        ("d1", MemberHealth::Offline),
        ("d2", MemberHealth::Offline),
        ("d3", MemberHealth::Healthy),
        ("d4", MemberHealth::Healthy),
        ("d5", MemberHealth::Healthy),
    ]);
    let got = status(&c, &pieces, &three_silent);
    assert_eq!(got.pieces_present, 6);
    assert_eq!(got.pieces_verified, 3);
    assert_eq!(got.pieces_unreachable, 3);
    assert!(
        !got.readable,
        "three reachable shards cannot rebuild a chunk"
    );
    assert!(!got.unrecoverable, "the bytes are out of sight, not gone");
    assert!(got.degraded);
}

#[test]
fn ec_unverified_and_stale_shards_are_counted_per_shard() {
    let id = chunk_id('c');
    let c = ec(&id, 16 * MIB);
    let pieces = [
        shard(&id, 0, "d0", S::Unverified),
        shard(&id, 1, "d1", S::Stale),
        shard(&id, 2, "d2", S::Present),
        shard(&id, 3, "d3", S::Present),
        shard(&id, 4, "d4", S::Present),
        shard(&id, 5, "d5", S::Present),
    ];
    let got = status(&c, &pieces, &all_healthy());
    assert_eq!(got.pieces_present, 6);
    assert_eq!(got.pieces_verified, 4);
    assert_eq!(got.pieces_unverified, 1);
    assert_eq!(got.pieces_stale, 1);
    assert_eq!(got.pieces_missing, 0);
    assert!(got.readable, "six reachable shards, all of them usable");
    assert!(got.degraded);
    assert!(!got.unrecoverable);
}

#[test]
fn rows_of_another_chunk_are_not_counted() {
    let id = chunk_id('a');
    let other = chunk_id('b');
    let c = single(&id, 4096);
    let pieces = [
        primary(&other, "d0", S::Present),
        primary(&other, "d1", S::Present),
    ];
    let got = status(&c, &pieces, &all_healthy());
    assert_eq!(got.pieces_present, 0);
    assert_eq!(got.pieces_missing, 1);
    assert!(got.unrecoverable);
}

#[test]
fn rows_with_the_wrong_role_for_the_encoding_are_ignored() {
    let id = chunk_id('a');
    let c = single(&id, 4096);
    let pieces = [s3drive_catalog::pool::PieceRow {
        piece_index: 1,
        ..piece(&id, 1, PieceRole::Shard, "d0", S::Present)
    }];
    let got = status(&c, &pieces, &all_healthy());
    assert_eq!(got.pieces_present, 0, "a shard row is not a raw piece");

    let e = ec(&id, 16 * MIB);
    let raw_row = primary(&id, "d0", S::Present);
    let got = status(&e, &[raw_row], &all_healthy());
    assert_eq!(got.pieces_present, 0, "a raw row is not an EC shard");
    assert!(got.unrecoverable);
}

#[test]
fn a_duplicated_member_row_counts_once_with_the_strongest_state() {
    let id = chunk_id('b');
    let c = mirror(&id, 4096);
    let pieces = [
        primary(&id, "d0", S::Stale),
        primary(&id, "d0", S::Present),
        replica(&id, "d1", S::Present),
    ];
    let got = status(&c, &pieces, &all_healthy());
    assert_eq!(got.pieces_present, 2, "one member, one copy");
    assert_eq!(got.pieces_verified, 2);
    assert_eq!(got.pieces_stale, 0);
    assert!(!got.degraded);
}

#[test]
fn a_duplicated_shard_index_counts_once_with_the_strongest_row() {
    let id = chunk_id('c');
    let c = ec(&id, 16 * MIB);
    let mut pieces = shards(&id, |_| S::Present);
    pieces[0] = shard(&id, 0, "d0", S::Stale);
    pieces.push(shard(&id, 0, "d5", S::Present));
    let got = status(&c, &pieces, &all_healthy());
    assert_eq!(got.pieces_present, 6);
    assert_eq!(got.pieces_verified, 6);
    assert_eq!(got.pieces_stale, 0);
    assert!(!got.degraded);
}

#[test]
fn extra_rows_never_overflow_the_counters() {
    let id = chunk_id('a');
    let c = single(&id, 4096);
    let pieces: Vec<_> = (0..300)
        .map(|n| {
            // 300 distinct members d0..d299, all present
            primary(&id, &format!("m{n:03}"), S::Present)
        })
        .collect();
    let health: MemberHealthMap = pieces.iter().fold(MemberHealthMap::new(), |mut map, row| {
        map.set(
            &s3drive_pool::MemberId::new(row.member_id.clone()).unwrap(),
            MemberHealth::Healthy,
        );
        map
    });
    let got = status(&c, &pieces, &health);
    assert_eq!(got.pieces_expected, 1);
    assert_eq!(got.pieces_present, u8::MAX, "saturates, never wraps");
    assert_eq!(got.pieces_missing, 0);
    assert!(!got.degraded);
    assert!(got.readable);
}

#[test]
fn an_empty_piece_list_is_a_missing_chunk_not_a_panic() {
    let id = chunk_id('a');
    let got = status(&single(&id, 1), &[], &MemberHealthMap::new());
    assert_eq!(got.pieces_expected, 1);
    assert_eq!(got.pieces_missing, 1);
    assert!(got.degraded);
    assert!(!got.readable);
    assert!(got.unrecoverable);

    let got = status(&ec(&id, 16 * MIB), &[], &MemberHealthMap::new());
    assert_eq!(got.pieces_expected, 6);
    assert_eq!(got.pieces_missing, 6);
    assert!(got.degraded);
    assert!(!got.readable);
    assert!(got.unrecoverable);
}
