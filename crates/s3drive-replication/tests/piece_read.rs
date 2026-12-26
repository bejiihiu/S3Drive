//! `pieces::read_order`: which piece of a chunk to try first.
//!
//! The order is a statement about trust and reachability: a reachable verified
//! piece beats an unverified one, a data shard beats a parity shard (one GET
//! instead of four and a decode), a silent member is tried last and never
//! first, and the tail is settled by latency and member id so the same rows
//! always give the same list. A `missing` row is not in the list at all.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::cell::Cell;
use std::collections::HashMap;

use s3drive_catalog::pool::{PieceRow, PieceState as S};
use s3drive_pool::{MemberHealth, MemberId};
use s3drive_replication::MemberHealthMap;
use s3drive_replication::pieces::read_order;

use support::*;

fn no_latency(_: &MemberId) -> Option<u32> {
    None
}

fn no_health() -> MemberHealthMap {
    all_healthy()
}

/// Labels for the returned indices, so an assertion reads like the order.
fn labels(pieces: &[PieceRow], order: &[usize]) -> Vec<String> {
    order
        .iter()
        .map(|&index| {
            let row = &pieces[index];
            if row.role == s3drive_catalog::pool::PieceRole::Shard {
                format!("{}:{}", row.piece_index, row.member_id)
            } else {
                format!("{:?}:{}", row.role, row.member_id)
            }
        })
        .collect()
}

#[test]
fn an_empty_slice_has_nothing_to_order() {
    assert!(read_order(&[], &no_health(), &no_latency).is_empty());
}

#[test]
fn the_result_is_indices_into_the_given_slice() {
    let id = chunk_id('b');
    let pieces = [
        replica(&id, "d1", S::Present),
        primary(&id, "d0", S::Present),
    ];
    let order = read_order(&pieces, &no_health(), &no_latency);
    assert_eq!(order, vec![1, 0], "the primary is pieces[1] here");
    assert_eq!(labels(&pieces, &order), ["Primary:d0", "Replica:d1"]);
}

#[test]
fn missing_rows_are_not_in_the_order() {
    let id = chunk_id('b');
    let pieces = [
        primary(&id, "d0", S::Missing),
        replica(&id, "d1", S::Present),
        replica(&id, "d2", S::Missing),
    ];
    let order = read_order(&pieces, &no_health(), &no_latency);
    assert_eq!(
        order,
        vec![1],
        "the catalog already said the bytes are gone"
    );
}

#[test]
fn verified_beats_unverified_even_when_the_unverified_piece_is_the_primary() {
    let id = chunk_id('b');
    let pieces = [primary(&id, "d0", S::Stale), replica(&id, "d1", S::Present)];
    let order = read_order(&pieces, &no_health(), &no_latency);
    assert_eq!(labels(&pieces, &order), ["Replica:d1", "Primary:d0"]);
}

#[test]
fn unverified_beats_unverified_by_the_primary_role() {
    let id = chunk_id('b');
    let pieces = [
        replica(&id, "d1", S::Unverified),
        primary(&id, "d0", S::Unverified),
    ];
    let order = read_order(&pieces, &no_health(), &no_latency);
    assert_eq!(labels(&pieces, &order), ["Primary:d0", "Replica:d1"]);
}

#[test]
fn a_silent_member_is_tried_last_and_never_first() {
    let id = chunk_id('b');
    let pieces = [
        primary(&id, "d0", S::Present),
        replica(&id, "d1", S::Present),
    ];
    let health = health(&[("d0", MemberHealth::Offline), ("d1", MemberHealth::Healthy)]);
    let order = read_order(&pieces, &health, &no_latency);
    assert_eq!(labels(&pieces, &order), ["Replica:d1", "Primary:d0"]);
}

#[test]
fn a_reachable_stale_copy_beats_a_silent_present_one() {
    let id = chunk_id('b');
    let pieces = [primary(&id, "d0", S::Present), replica(&id, "d1", S::Stale)];
    let health = health(&[("d0", MemberHealth::Offline), ("d1", MemberHealth::Healthy)]);
    let order = read_order(&pieces, &health, &no_latency);
    assert_eq!(
        labels(&pieces, &order),
        ["Replica:d1", "Primary:d0"],
        "a round trip to a silent member is still the worst try"
    );
}

#[test]
fn a_member_nobody_observed_is_ordered_like_an_offline_one() {
    let id = chunk_id('b');
    let pieces = [
        primary(&id, "d0", S::Present),
        replica(&id, "d1", S::Present),
    ];
    // d0 is not in the map at all: silence is not health
    let map = health(&[("d1", MemberHealth::Healthy)]);
    let order = read_order(&pieces, &map, &no_latency);
    assert_eq!(labels(&pieces, &order), ["Replica:d1", "Primary:d0"]);
}

#[test]
fn every_silent_copy_stays_in_the_list_as_a_last_resort() {
    let id = chunk_id('b');
    let pieces = [
        primary(&id, "d0", S::Present),
        replica(&id, "d1", S::Present),
    ];
    let map = health(&[("d0", MemberHealth::Offline), ("d1", MemberHealth::Offline)]);
    let order = read_order(&pieces, &map, &no_latency);
    assert_eq!(order.len(), 2);
    assert_eq!(labels(&pieces, &order), ["Primary:d0", "Replica:d1"]);
}

#[test]
fn lower_latency_wins_inside_a_tier_and_no_sample_sorts_last() {
    let id = chunk_id('c');
    let rows = shards(&id, |_| S::Present);
    let latencies: HashMap<&str, u32> = [
        ("d0", 100),
        ("d1", 900),
        ("d2", 500),
        ("d4", 10),
        ("d5", 20),
    ]
    .into_iter()
    .collect();
    let latency = |member: &MemberId| latencies.get(member.as_str()).copied();
    let order = read_order(&rows, &no_health(), &latency);
    assert_eq!(
        labels(&rows, &order),
        [
            "0:d0", // data shards: 100, 500, 900, then the unmeasured one
            "2:d2", "1:d1", "3:d3", "4:d4", // parity: 10 then 20
            "5:d5",
        ]
    );
}

#[test]
fn data_shards_come_before_parity_even_when_parity_is_faster() {
    let id = chunk_id('c');
    let rows = shards(&id, |_| S::Present);
    let latency = |member: &MemberId| {
        if member.as_str().starts_with('d') && matches!(member.as_str(), "d4" | "d5") {
            Some(1)
        } else {
            Some(999)
        }
    };
    let order = read_order(&rows, &no_health(), &latency);
    let got = labels(&rows, &order);
    assert_eq!(got[..4], ["0:d0", "1:d1", "2:d2", "3:d3"]);
    assert_eq!(got[4..], ["4:d4", "5:d5"]);
}

#[test]
fn verification_outranks_the_data_shard_preference() {
    let id = chunk_id('c');
    let mut rows = shards(&id, |_| S::Present);
    rows[0] = shard(&id, 0, "d0", S::Unverified);
    let order = read_order(&rows, &no_health(), &no_latency);
    let got = labels(&rows, &order);
    assert_eq!(
        got[..5],
        ["1:d1", "2:d2", "3:d3", "4:d4", "5:d5"],
        "the verified shards come first, data before parity"
    );
    assert_eq!(got[5], "0:d0", "the unverified data shard is last");
}

#[test]
fn a_healthier_member_wins_inside_a_tier() {
    let id = chunk_id('c');
    let rows = shards(&id, |_| S::Present);
    let map = health(&[
        ("d0", MemberHealth::Full),
        ("d1", MemberHealth::ReadOnly),
        ("d2", MemberHealth::Degraded),
        ("d3", MemberHealth::Healthy),
        ("d4", MemberHealth::Healthy),
        ("d5", MemberHealth::Healthy),
    ]);
    let order = read_order(&rows, &map, &no_latency);
    assert_eq!(
        labels(&rows, &order)[..4],
        ["3:d3", "2:d2", "1:d1", "0:d0"],
        "healthy, degraded, read-only, full — all answering, in that order"
    );
}

#[test]
fn the_shard_index_breaks_a_health_and_latency_tie() {
    let id = chunk_id('c');
    let mut rows = shards(&id, |_| S::Present);
    rows.reverse();
    let order = read_order(&rows, &no_health(), &no_latency);
    let got = labels(&rows, &order);
    assert_eq!(got, ["0:d0", "1:d1", "2:d2", "3:d3", "4:d4", "5:d5"]);
}

#[test]
fn the_member_id_breaks_the_final_tie() {
    let id = chunk_id('a');
    // corrupt catalog: two rows claiming the same raw primary role
    let pieces = [
        primary(&id, "d2", S::Present),
        primary(&id, "d1", S::Present),
    ];
    let order = read_order(&pieces, &no_health(), &no_latency);
    assert_eq!(order, vec![1, 0], "d1 before d2");
}

#[test]
fn permuting_the_input_does_not_change_the_order() {
    let id = chunk_id('c');
    let rows: Vec<_> = (0..6)
        .map(|index| {
            let state = match index {
                0 => S::Present,
                1 => S::Unverified,
                2 => S::Stale,
                3 => S::Present,
                4 => S::Present,
                _ => S::Missing,
            };
            shard(&id, index, member_name(index), state)
        })
        .collect();
    let map = health(&[
        ("d0", MemberHealth::Healthy),
        ("d1", MemberHealth::Healthy),
        ("d2", MemberHealth::Degraded),
        ("d3", MemberHealth::Offline),
        ("d4", MemberHealth::Full),
        ("d5", MemberHealth::Healthy),
    ]);
    let latency = |member: &MemberId| match member.as_str() {
        "d0" => Some(50),
        "d1" => Some(10),
        "d2" => Some(5),
        "d4" => None,
        _ => Some(99),
    };

    let reference: Vec<(u8, String)> = read_order(&rows, &map, &latency)
        .into_iter()
        .map(|index| (rows[index].piece_index, rows[index].member_id.clone()))
        .collect();

    assert_eq!(
        reference,
        vec![
            (0, "d0".into()), // reachable verified data, 50 µs
            (4, "d4".into()), // reachable verified parity, unmeasured
            (1, "d1".into()), // reachable unverified data, healthy
            (2, "d2".into()), // reachable unverified data, degraded
            (3, "d3".into()), // offline verified data, last
        ]
    );

    for shift in 1..rows.len() {
        let mut rotated = rows.clone();
        rotated.rotate_left(shift);
        let got: Vec<(u8, String)> = read_order(&rotated, &map, &latency)
            .into_iter()
            .map(|index| (rotated[index].piece_index, rotated[index].member_id.clone()))
            .collect();
        assert_eq!(got, reference, "rotation {shift}");
    }
}

#[test]
fn an_unreadable_member_id_sorts_last_and_never_reaches_the_latency_hook() {
    let id = chunk_id('a');
    let pieces = [
        primary(&id, "not a member", S::Present),
        primary(&id, "d0", S::Present),
    ];
    let calls = Cell::new(0_u32);
    let latency = |_: &MemberId| {
        calls.set(calls.get() + 1);
        Some(1)
    };
    let order = read_order(&pieces, &no_health(), &latency);
    assert_eq!(order, vec![1, 0], "the unparseable id is unreachable");
    assert_eq!(
        calls.get(),
        1,
        "the hook is asked only for a valid member id"
    );
}

#[test]
fn the_latency_hook_receives_the_parsed_member_ids() {
    let id = chunk_id('b');
    let pieces = [
        primary(&id, "d0", S::Present),
        replica(&id, "d1", S::Present),
    ];
    let seen = std::cell::RefCell::new(Vec::new());
    let latency = |member: &MemberId| {
        seen.borrow_mut().push(member.as_str().to_owned());
        None
    };
    let order = read_order(&pieces, &no_health(), &latency);
    assert_eq!(order.len(), 2);
    let mut seen = seen.into_inner();
    seen.sort();
    assert_eq!(seen, ["d0", "d1"]);
}
