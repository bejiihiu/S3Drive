//! `pieces::repair_tasks` for ec-4-2 chunks: missing and untrusted shards are
//! rebuilt from four verified shards, on a member that holds nothing of this
//! chunk and in a failure domain no surviving shard occupies.
//!
//! Four of six is the line: with three shards left the chunk is unrecoverable,
//! with four present but fewer than four verified and answering the plan waits
//! instead of rebuilding from bytes nobody vouched for.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use s3drive_catalog::pool::{ChunkId, PieceRole, PieceState as S};
use s3drive_pool::{MemberHealth, MemberId};
use s3drive_replication::ReplicationError;
use s3drive_replication::pieces::{RepairTask, repair_tasks};

use support::*;

fn mid(name: &str) -> MemberId {
    MemberId::new(name).unwrap()
}

fn hex(id: &ChunkId) -> String {
    id.to_string()
}

/// Candidates for every default shard member `d0`..`d5` plus extra members.
fn cands_with(extras: &[(&str, &str)], free: u64) -> Vec<s3drive_pool::PieceCandidate> {
    let mut pairs = vec![
        ("d0", "named:d0"),
        ("d1", "named:d1"),
        ("d2", "named:d2"),
        ("d3", "named:d3"),
        ("d4", "named:d4"),
        ("d5", "named:d5"),
    ];
    pairs.extend_from_slice(extras);
    candidates(&pairs, free)
}

#[test]
fn a_missing_shard_rebuilds_in_place_from_four_verified_shards_data_first() {
    let id = chunk_id('c');
    let c = ec(&id, 16 * MIB);
    let pieces = [
        shard(&id, 0, "d0", S::Present),
        shard(&id, 1, "d1", S::Present),
        shard(&id, 2, "d2", S::Present),
        shard(&id, 3, "d3", S::Missing),
        shard(&id, 4, "d4", S::Present),
        shard(&id, 5, "d5", S::Present),
    ];
    let cands = cands_with(&[], 64 * MIB);
    let tasks = repair_tasks(&c, &pieces, &all_healthy(), &cands).unwrap();
    assert_eq!(
        tasks,
        vec![RepairTask {
            chunk_id: id.clone(),
            piece_index: 3,
            role: PieceRole::Shard,
            target: mid("d3"),
            missing_member: Some(mid("d3")),
            // data shards 0, 1, 2 then parity 4 — four verified shards, all
            // reachable, data first so the decoder gets originals
            source: vec![0, 1, 2, 4],
            source_members: vec![mid("d0"), mid("d1"), mid("d2"), mid("d4")],
            bytes: 4 * MIB,
        }]
    );
}

#[test]
fn two_lost_shards_take_distinct_members_and_domains() {
    let id = chunk_id('c');
    let c = ec(&id, 4096); // shard = ceil(4096/4) = 1024, already even
    let pieces = [
        shard(&id, 0, "d0", S::Present),
        shard(&id, 1, "d1", S::Present),
        shard(&id, 2, "d2", S::Present),
        shard(&id, 3, "d3", S::Present),
        shard(&id, 4, "d4", S::Missing),
        shard(&id, 5, "d5", S::Missing),
    ];
    // d4 and d5 are gone from the pool; three fresh members are in fresh domains
    let cands = vec![
        candidate("d0", "named:d0", MemberHealth::Healthy, MIB),
        candidate("d1", "named:d1", MemberHealth::Healthy, MIB),
        candidate("d2", "named:d2", MemberHealth::Healthy, MIB),
        candidate("d3", "named:d3", MemberHealth::Healthy, MIB),
        candidate("x4", "named:x4", MemberHealth::Healthy, 10_000),
        candidate("x5", "named:x5", MemberHealth::Healthy, 10_000),
        candidate("x6", "named:x6", MemberHealth::Healthy, 10_000),
    ];
    let tasks = repair_tasks(&c, &pieces, &all_healthy(), &cands).unwrap();
    assert_eq!(tasks.len(), 2);

    assert_eq!(tasks[0].piece_index, 4);
    assert_eq!(tasks[0].target, mid("x4"), "first free choice");
    assert_eq!(tasks[0].missing_member, Some(mid("d4")));
    assert_eq!(tasks[0].source, vec![0, 1, 2, 3]);
    assert_eq!(
        tasks[0].source_members,
        vec![mid("d0"), mid("d1"), mid("d2"), mid("d3")]
    );
    assert_eq!(tasks[0].bytes, 1024);

    assert_eq!(tasks[1].piece_index, 5);
    assert_eq!(
        tasks[1].target,
        mid("x5"),
        "x4 took its piece: the second shard gets another member and domain"
    );
    assert_eq!(tasks[1].missing_member, Some(mid("d5")));
    assert_ne!(tasks[0].target, tasks[1].target);
}

#[test]
fn a_stale_shard_is_rebuilt_in_a_free_domain_and_not_on_its_own_member() {
    let id = chunk_id('c');
    let c = ec(&id, 16 * MIB);
    let pieces = [
        shard(&id, 0, "d0", S::Present),
        shard(&id, 1, "d1", S::Present),
        shard(&id, 2, "d2", S::Stale),
        shard(&id, 3, "d3", S::Present),
        shard(&id, 4, "d4", S::Present),
        shard(&id, 5, "d5", S::Present),
    ];
    let cands = vec![
        candidate("d0", "named:d0", MemberHealth::Healthy, MIB),
        candidate("d1", "named:d1", MemberHealth::Healthy, MIB),
        candidate("d3", "named:d3", MemberHealth::Healthy, MIB),
        candidate("d4", "named:d4", MemberHealth::Healthy, MIB),
        candidate("d5", "named:d5", MemberHealth::Healthy, MIB),
        // d2 holds the stale bytes: not a target
        candidate("d2", "named:d2", MemberHealth::Healthy, 64 * MIB),
        // another member in the shard's own (now free) domain
        candidate("x2", "named:d2", MemberHealth::Healthy, 5 * MIB),
        // a roomier fresh domain: the reclaimed domain still wins
        candidate("y7", "named:d7", MemberHealth::Healthy, 100 * MIB),
    ];
    let tasks = repair_tasks(&c, &pieces, &all_healthy(), &cands).unwrap();
    assert_eq!(tasks.len(), 1);
    let task = &tasks[0];
    assert_eq!(task.piece_index, 2);
    assert_eq!(task.role, PieceRole::Shard);
    assert_eq!(task.target, mid("x2"));
    assert_eq!(task.missing_member, Some(mid("d2")));
    assert_eq!(task.source, vec![0, 1, 3, 4]);
    assert_eq!(
        task.source_members,
        vec![mid("d0"), mid("d1"), mid("d3"), mid("d4")]
    );
    assert_eq!(task.bytes, 4 * MIB);
}

#[test]
fn three_present_shards_are_unrecoverable_and_four_are_not() {
    let id = chunk_id('c');
    let c = ec(&id, 16 * MIB);
    let cands = cands_with(&[("x4", "named:x4"), ("x5", "named:x5")], MIB);

    for alive in 0..=3_u8 {
        let pieces: Vec<_> = (0..alive)
            .map(|index| {
                let state = if index < alive {
                    S::Present
                } else {
                    S::Missing
                };
                shard(&id, index, member_name(index), state)
            })
            .collect();
        assert_eq!(
            repair_tasks(&c, &pieces, &all_healthy(), &cands),
            Err(ReplicationError::Unrecoverable {
                chunk_id: hex(&id),
                available: alive,
                needed: 4,
            }),
            "alive {alive}"
        );
    }

    let four = [
        shard(&id, 0, "d0", S::Present),
        shard(&id, 1, "d1", S::Present),
        shard(&id, 2, "d2", S::Present),
        shard(&id, 3, "d3", S::Present),
        shard(&id, 4, "d4", S::Missing),
        shard(&id, 5, "d5", S::Missing),
    ];
    // d4 and d5 are gone from the pool: two fresh members take the shards
    let two_fresh = vec![
        candidate("d0", "named:d0", MemberHealth::Healthy, MIB),
        candidate("d1", "named:d1", MemberHealth::Healthy, MIB),
        candidate("d2", "named:d2", MemberHealth::Healthy, MIB),
        candidate("d3", "named:d3", MemberHealth::Healthy, MIB),
        candidate("x4", "named:x4", MemberHealth::Healthy, 64 * MIB),
        candidate("x5", "named:x5", MemberHealth::Healthy, 64 * MIB),
    ];
    let tasks = repair_tasks(&c, &four, &all_healthy(), &two_fresh).unwrap();
    assert_eq!(tasks.len(), 2);
    for task in &tasks {
        assert_eq!(task.source, vec![0, 1, 2, 3]);
    }
    assert_eq!(
        tasks.iter().map(|t| t.target.clone()).collect::<Vec<_>>(),
        vec![mid("x4"), mid("x5")]
    );
}

#[test]
fn four_present_but_only_three_reachable_shards_wait_for_a_member() {
    let id = chunk_id('c');
    let c = ec(&id, 16 * MIB);
    let pieces = [
        shard(&id, 0, "d0", S::Present),
        shard(&id, 1, "d1", S::Present),
        shard(&id, 2, "d2", S::Present),
        shard(&id, 3, "d3", S::Present),
        shard(&id, 4, "d4", S::Missing),
        shard(&id, 5, "d5", S::Missing),
    ];
    let map = health(&[
        ("d0", MemberHealth::Healthy),
        ("d1", MemberHealth::Healthy),
        ("d2", MemberHealth::Healthy),
        ("d3", MemberHealth::Offline),
        ("d4", MemberHealth::Healthy),
        ("d5", MemberHealth::Healthy),
    ]);
    let cands = cands_with(&[], 64 * MIB);
    assert_eq!(
        repair_tasks(&c, &pieces, &map, &cands),
        Err(ReplicationError::NoPieceSource {
            chunk_id: hex(&id),
            piece_index: 4,
        }),
        "d3 still holds a verified shard; wait for it instead of rebuilding from three"
    );
}

#[test]
fn too_few_trusted_shards_with_enough_present_bytes_wait() {
    let id = chunk_id('c');
    let c = ec(&id, 16 * MIB);
    let pieces = [
        shard(&id, 0, "d0", S::Unverified),
        shard(&id, 1, "d1", S::Unverified),
        shard(&id, 2, "d2", S::Stale),
        shard(&id, 3, "d3", S::Present),
        shard(&id, 4, "d4", S::Present),
        shard(&id, 5, "d5", S::Present),
    ];
    let cands = cands_with(&[], 64 * MIB);
    assert_eq!(
        repair_tasks(&c, &pieces, &all_healthy(), &cands),
        Err(ReplicationError::NoPieceSource {
            chunk_id: hex(&id),
            piece_index: 0,
        }),
        "six shards hold bytes, only three are verified and answering"
    );
}

#[test]
fn a_missing_and_a_stale_shard_both_get_tasks_in_shard_order() {
    let id = chunk_id('c');
    let c = ec(&id, 4096);
    let pieces = [
        shard(&id, 0, "d0", S::Present),
        shard(&id, 1, "d1", S::Present),
        shard(&id, 2, "d2", S::Present),
        shard(&id, 3, "d3", S::Present),
        shard(&id, 4, "d4", S::Stale),
        shard(&id, 5, "d5", S::Missing),
    ];
    let cands = vec![
        candidate("d0", "named:d0", MemberHealth::Healthy, MIB),
        candidate("d1", "named:d1", MemberHealth::Healthy, MIB),
        candidate("d2", "named:d2", MemberHealth::Healthy, MIB),
        candidate("d3", "named:d3", MemberHealth::Healthy, MIB),
        // d4 holds the stale shard; x4 is the free member in its domain
        candidate("d4", "named:d4", MemberHealth::Healthy, 64 * MIB),
        candidate("x4", "named:d4", MemberHealth::Healthy, 5000),
        // d5 lost its shard and can take it back
        candidate("d5", "named:d5", MemberHealth::Healthy, 10_000),
        candidate("y9", "named:d9", MemberHealth::Healthy, 100 * MIB),
    ];
    let tasks = repair_tasks(&c, &pieces, &all_healthy(), &cands).unwrap();
    assert_eq!(tasks.len(), 2);
    assert_eq!(tasks[0].piece_index, 4);
    assert_eq!(tasks[0].target, mid("x4"));
    assert_eq!(tasks[0].missing_member, Some(mid("d4")));
    assert_eq!(tasks[1].piece_index, 5);
    assert_eq!(tasks[1].target, mid("d5"));
    assert_eq!(tasks[1].missing_member, Some(mid("d5")));
    for task in &tasks {
        assert_eq!(task.source, vec![0, 1, 2, 3]);
        assert_eq!(task.bytes, 1024);
    }
}

#[test]
fn an_absent_shard_row_has_no_missing_member_and_goes_to_the_roomiest_member() {
    let id = chunk_id('c');
    let c = ec(&id, 16 * MIB);
    let pieces = [
        shard(&id, 0, "d0", S::Present),
        shard(&id, 1, "d1", S::Present),
        shard(&id, 2, "d2", S::Present),
        shard(&id, 4, "d4", S::Present),
        shard(&id, 5, "d5", S::Present),
    ];
    let cands = cands_with(&[("d6", "named:d6")], 10 * MIB);
    let tasks = repair_tasks(&c, &pieces, &all_healthy(), &cands).unwrap();
    assert_eq!(tasks.len(), 1);
    let task = &tasks[0];
    assert_eq!(task.piece_index, 3);
    assert_eq!(task.missing_member, None);
    assert_eq!(task.target, mid("d3"), "free domain, id breaks the tie");
    assert_eq!(task.source, vec![0, 1, 2, 4]);
}

#[test]
fn a_member_that_holds_any_shard_of_the_chunk_is_never_a_target() {
    let id = chunk_id('c');
    let c = ec(&id, 16 * MIB);
    let pieces = [
        shard(&id, 0, "d0", S::Present),
        shard(&id, 1, "d1", S::Present),
        shard(&id, 2, "d2", S::Present),
        shard(&id, 3, "d3", S::Present),
        shard(&id, 4, "d4", S::Present),
        shard(&id, 5, "d5", S::Missing),
    ];
    // d0 is the roomiest member in a domain of its own... which is held, and
    // it has a piece: both reasons refuse it. d5 lost its shard, x9 is fresh.
    let cands = vec![
        candidate("d0", "named:d0", MemberHealth::Healthy, 1000 * MIB),
        candidate("d5", "named:d5", MemberHealth::Healthy, 10 * MIB),
        candidate("x9", "named:x9", MemberHealth::Healthy, 100 * MIB),
    ];
    let tasks = repair_tasks(&c, &pieces, &all_healthy(), &cands).unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(
        tasks[0].target,
        mid("d5"),
        "in-place restore wins over room"
    );
}

#[test]
fn ec_repair_is_unsatisfiable_when_no_free_domain_is_left() {
    let id = chunk_id('c');
    let c = ec(&id, 16 * MIB);
    let pieces = [
        shard(&id, 0, "d0", S::Present),
        shard(&id, 1, "d1", S::Present),
        shard(&id, 2, "d2", S::Present),
        shard(&id, 3, "d3", S::Present),
        shard(&id, 4, "d4", S::Present),
        shard(&id, 5, "d5", S::Missing),
    ];
    // every candidate sits in a domain a surviving shard already occupies
    let cands = vec![
        candidate("d0", "named:d0", MemberHealth::Healthy, MIB),
        candidate("d1", "named:d1", MemberHealth::Healthy, MIB),
        candidate("d2", "named:d2", MemberHealth::Healthy, MIB),
        candidate("d3", "named:d3", MemberHealth::Healthy, MIB),
        candidate("d4", "named:d4", MemberHealth::Healthy, MIB),
        candidate("e0", "named:d0", MemberHealth::Healthy, 64 * MIB),
        candidate("e1", "named:d1", MemberHealth::Healthy, 64 * MIB),
    ];
    assert_eq!(
        repair_tasks(&c, &pieces, &all_healthy(), &cands),
        Err(ReplicationError::PieceUnsatisfiable {
            chunk_id: hex(&id),
            piece_index: 5,
            domains_used: 5,
            domains_free: 0,
            candidates: 7,
        })
    );
}

#[test]
fn ec_repair_with_no_candidates_at_all_is_unsatisfiable() {
    let id = chunk_id('c');
    let c = ec(&id, 16 * MIB);
    let pieces = [
        shard(&id, 0, "d0", S::Present),
        shard(&id, 1, "d1", S::Present),
        shard(&id, 2, "d2", S::Present),
        shard(&id, 3, "d3", S::Missing),
        shard(&id, 4, "d4", S::Present),
        shard(&id, 5, "d5", S::Present),
    ];
    assert_eq!(
        repair_tasks(&c, &pieces, &all_healthy(), &[]),
        Err(ReplicationError::PieceUnsatisfiable {
            chunk_id: hex(&id),
            piece_index: 3,
            domains_used: 0,
            domains_free: 0,
            candidates: 0,
        })
    );
}

#[test]
fn task_bytes_are_the_rounded_even_shard_size() {
    let id = chunk_id('c');
    for (size, shard_bytes) in [
        (10_u64, 4_u64),          // ceil(10/4)=3, rounded up to even
        (13, 4),                  // ceil(13/4)=4
        (16, 4),                  // ceil(16/4)=4
        (17, 6),                  // ceil(17/4)=5, rounded up to even
        (4 * MIB + 1, 1_048_578), // ceil/4=1_048_577 -> even
        (16 * MIB, 4 * MIB),
        (64 * MIB, 16 * MIB),
    ] {
        let c = ec(&id, size);
        let pieces = [
            shard(&id, 0, "d0", S::Present),
            shard(&id, 1, "d1", S::Present),
            shard(&id, 2, "d2", S::Present),
            shard(&id, 3, "d3", S::Missing),
            shard(&id, 4, "d4", S::Present),
            shard(&id, 5, "d5", S::Present),
        ];
        let tasks = repair_tasks(&c, &pieces, &all_healthy(), &cands_with(&[], 64 * MIB)).unwrap();
        assert_eq!(tasks.len(), 1, "size {size}");
        assert_eq!(tasks[0].bytes, shard_bytes, "size {size}");
    }
}

#[test]
fn ec_rows_of_another_chunk_are_ignored() {
    let id = chunk_id('c');
    let other = chunk_id('d');
    let c = ec(&id, 16 * MIB);
    let mut pieces = vec![
        shard(&id, 0, "d0", S::Present),
        shard(&id, 1, "d1", S::Present),
        shard(&id, 2, "d2", S::Present),
        shard(&id, 3, "d3", S::Missing),
        shard(&id, 4, "d4", S::Present),
        shard(&id, 5, "d5", S::Present),
    ];
    // the other chunk's shards are all present, including the index we lost here
    pieces.extend(shards(&other, |_| S::Present));
    let cands = cands_with(&[], 64 * MIB);
    let tasks = repair_tasks(&c, &pieces, &all_healthy(), &cands).unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].piece_index, 3);
    assert_eq!(tasks[0].chunk_id, id);
}

#[test]
fn a_huge_chunk_size_does_not_overflow_the_shard_bytes() {
    let id = chunk_id('c');
    // build the row by hand: the fixture sizes block digests from the length
    let c = s3drive_catalog::pool::ChunkRow {
        size: u64::MAX,
        ..ec(&id, 16 * MIB)
    };
    let pieces = [
        shard(&id, 0, "d0", S::Present),
        shard(&id, 1, "d1", S::Present),
        shard(&id, 2, "d2", S::Present),
        shard(&id, 3, "d3", S::Missing),
        shard(&id, 4, "d4", S::Present),
        shard(&id, 5, "d5", S::Present),
    ];
    let cands = cands_with(&[], u64::MAX);
    let tasks = repair_tasks(&c, &pieces, &all_healthy(), &cands).unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].bytes, u64::from(u32::MAX));
}

#[test]
fn an_empty_piece_list_is_unrecoverable_not_a_panic() {
    let id = chunk_id('c');
    let c = ec(&id, 16 * MIB);
    assert_eq!(
        repair_tasks(&c, &[], &all_healthy(), &cands_with(&[], MIB)),
        Err(ReplicationError::Unrecoverable {
            chunk_id: hex(&id),
            available: 0,
            needed: 4,
        })
    );
}
