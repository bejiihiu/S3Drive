//! `pieces::repair_tasks` for raw chunks: what to fix, where it may go, and
//! what it is copied from.
//!
//! A repair is a promise, not a count: an offline member is not a lost copy,
//! a target is never a member that already holds bytes of the chunk and never
//! a failure domain a surviving piece occupies, and a chunk with bytes left to
//! rebuild from is never called unrecoverable.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use s3drive_catalog::pool::{ChunkId, PieceRole, PieceState as S};
use s3drive_pool::{
    ConditionalWriteSupport, MemberHealth, MemberId, MemberLifecycle, PieceCandidate,
};
use s3drive_replication::ReplicationError;
use s3drive_replication::pieces::{RepairTask, repair_tasks};

use support::*;

fn mid(name: &str) -> MemberId {
    MemberId::new(name).unwrap()
}

fn hex(id: &ChunkId) -> String {
    id.to_string()
}

#[test]
fn a_whole_chunk_plans_nothing() {
    let id = chunk_id('a');
    let s = single(&id, 4096);
    assert_eq!(
        repair_tasks(&s, &[primary(&id, "d0", S::Present)], &all_healthy(), &[]),
        Ok(vec![])
    );
    let m = mirror(&id, 4096);
    let both = [
        primary(&id, "d0", S::Present),
        replica(&id, "d1", S::Present),
    ];
    assert_eq!(repair_tasks(&m, &both, &all_healthy(), &[]), Ok(vec![]));
    let e = ec(&id, 16 * MIB);
    let six = shards(&id, |_| S::Present);
    assert_eq!(repair_tasks(&e, &six, &all_healthy(), &[]), Ok(vec![]));
}

#[test]
fn a_lost_mirror_replica_regrows_in_place_from_the_primary() {
    let id = chunk_id('b');
    let c = mirror(&id, 4096);
    let pieces = [
        primary(&id, "d0", S::Present),
        replica(&id, "d1", S::Missing),
    ];
    // d2 is roomier in a fresh domain, but d1 had the piece and can take it back
    let cands = vec![
        candidate("d0", "named:d0", MemberHealth::Healthy, MIB),
        candidate("d1", "named:d1", MemberHealth::Healthy, MIB),
        candidate("d2", "named:d2", MemberHealth::Healthy, 10 * MIB),
    ];
    let tasks = repair_tasks(&c, &pieces, &all_healthy(), &cands).unwrap();
    assert_eq!(
        tasks,
        vec![RepairTask {
            chunk_id: id.clone(),
            piece_index: 0,
            role: PieceRole::Replica,
            target: mid("d1"),
            missing_member: Some(mid("d1")),
            source: vec![0],
            source_members: vec![mid("d0")],
            bytes: 4096,
        }]
    );
}

#[test]
fn a_lost_primary_regrows_in_place_from_the_replica() {
    let id = chunk_id('b');
    let c = mirror(&id, 4096);
    let pieces = [
        primary(&id, "d0", S::Missing),
        replica(&id, "d1", S::Present),
    ];
    let cands = candidates(&[("d0", "named:d0"), ("d1", "named:d1")], MIB);
    let tasks = repair_tasks(&c, &pieces, &all_healthy(), &cands).unwrap();
    assert_eq!(tasks.len(), 1);
    let task = &tasks[0];
    assert_eq!(task.role, PieceRole::Primary);
    assert_eq!(task.target, mid("d0"));
    assert_eq!(task.missing_member, Some(mid("d0")));
    assert_eq!(task.source, vec![0]);
    assert_eq!(task.source_members, vec![mid("d1")]);
    assert_eq!(task.bytes, 4096);
}

#[test]
fn a_replica_that_never_landed_goes_to_the_roomiest_free_domain() {
    let id = chunk_id('b');
    let c = mirror(&id, 4096);
    let pieces = [primary(&id, "d0", S::Present)];
    let cands = vec![
        candidate("d0", "named:d0", MemberHealth::Healthy, 5000),
        candidate("d1", "named:d1", MemberHealth::Healthy, 1000),
        candidate("d2", "named:d2", MemberHealth::Healthy, 5000),
        candidate("d3", "named:d3", MemberHealth::Healthy, 5000),
        // same domain as the survivor: never a target
        candidate("d4", "named:d0", MemberHealth::Healthy, 9_999_999),
    ];
    let tasks = repair_tasks(&c, &pieces, &all_healthy(), &cands).unwrap();
    assert_eq!(tasks.len(), 1);
    let task = &tasks[0];
    assert_eq!(task.role, PieceRole::Replica);
    assert_eq!(
        task.target,
        mid("d2"),
        "roomiest free domain, id breaks the tie"
    );
    assert_eq!(task.missing_member, None);
    assert_eq!(task.source, vec![0]);
    assert_eq!(task.source_members, vec![mid("d0")]);
}

#[test]
fn a_lost_copy_never_lands_in_the_survivors_domain() {
    let id = chunk_id('b');
    let c = mirror(&id, 4096);
    let pieces = [
        primary(&id, "d0", S::Present),
        replica(&id, "d1", S::Missing),
    ];
    // d1 is gone from the pool; d2 shares d0's domain and is roomier
    let cands = vec![
        candidate("d0", "named:d0", MemberHealth::Healthy, MIB),
        candidate("d2", "named:d0", MemberHealth::Healthy, 100 * MIB),
        candidate("d3", "named:d3", MemberHealth::Healthy, 2 * MIB),
    ];
    let tasks = repair_tasks(&c, &pieces, &all_healthy(), &cands).unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].target, mid("d3"));
    assert_eq!(tasks[0].missing_member, Some(mid("d1")));
}

#[test]
fn in_place_restore_is_refused_when_the_lost_member_drifted_into_the_survivors_domain() {
    let id = chunk_id('b');
    let c = mirror(&id, 4096);
    let pieces = [
        primary(&id, "d0", S::Present),
        replica(&id, "d1", S::Missing),
    ];
    let cands = vec![
        candidate("d0", "named:d0", MemberHealth::Healthy, MIB),
        candidate("d1", "named:d0", MemberHealth::Healthy, 100 * MIB),
        candidate("d2", "named:d2", MemberHealth::Healthy, MIB),
    ];
    let tasks = repair_tasks(&c, &pieces, &all_healthy(), &cands).unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(
        tasks[0].target,
        mid("d2"),
        "same-domain in-place would leave mirror-2 with one domain"
    );
    assert_eq!(tasks[0].missing_member, Some(mid("d1")));
}

#[test]
fn a_member_in_a_lost_domain_is_preferred_over_a_roomier_fresh_one() {
    let id = chunk_id('b');
    let c = mirror(&id, 4096);
    let pieces = [
        primary(&id, "d0", S::Present),
        replica(&id, "d1", S::Missing),
    ];
    let cands = vec![
        candidate("d0", "named:d0", MemberHealth::Healthy, MIB),
        // d1 still exists in the pool (offline, so not a target): its domain is
        // known, and it is free again
        candidate("d1", "named:d1", MemberHealth::Offline, 100 * MIB),
        // another member in that lost domain
        candidate("d2", "named:d1", MemberHealth::Healthy, 5000),
        candidate("d3", "named:d3", MemberHealth::Healthy, 100 * MIB),
    ];
    let tasks = repair_tasks(&c, &pieces, &all_healthy(), &cands).unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].target, mid("d2"));
    assert_eq!(tasks[0].missing_member, Some(mid("d1")));
}

#[test]
fn an_ineligible_lost_member_falls_back_to_an_eligible_candidate() {
    let id = chunk_id('b');
    let c = mirror(&id, 4096);
    let pieces = [
        primary(&id, "d0", S::Present),
        replica(&id, "d1", S::Missing),
    ];
    let good = candidate("d2", "named:d2", MemberHealth::Healthy, MIB);

    let mut broken: Vec<PieceCandidate> = vec![
        candidate("d1", "named:d1", MemberHealth::Offline, 100 * MIB),
        {
            let mut c = candidate("d1", "named:d1", MemberHealth::Healthy, 100 * MIB);
            c.health = MemberHealth::Full;
            c
        },
        candidate("d1", "named:d1", MemberHealth::ReadOnly, 100 * MIB),
        {
            let mut c = candidate("d1", "named:d1", MemberHealth::Healthy, 100 * MIB);
            c.lifecycle = MemberLifecycle::Draining;
            c
        },
        {
            let mut c = candidate("d1", "named:d1", MemberHealth::Healthy, 100 * MIB);
            c.lifecycle = MemberLifecycle::Detached;
            c
        },
        {
            let mut c = candidate("d1", "named:d1", MemberHealth::Healthy, 100 * MIB);
            c.conditional_writes = ConditionalWriteSupport::Unavailable;
            c
        },
        {
            let mut c = candidate("d1", "named:d1", MemberHealth::Healthy, 100 * MIB);
            c.conditional_writes = ConditionalWriteSupport::Unknown;
            c
        },
        candidate("d1", "named:d1", MemberHealth::Healthy, 4095),
        {
            let mut c = candidate("d1", "named:d1", MemberHealth::Healthy, 100 * MIB);
            c.max_object_bytes = 4095;
            c
        },
    ];
    let base = candidate("d0", "named:d0", MemberHealth::Healthy, MIB);
    for bad in broken.drain(..) {
        let cands = vec![base.clone(), bad, good.clone()];
        let tasks = repair_tasks(&c, &pieces, &all_healthy(), &cands).unwrap();
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].target, mid("d2"), "{cands:?}");
        assert_eq!(tasks[0].missing_member, Some(mid("d1")));
    }
}

#[test]
fn two_lost_mirror_copies_are_unrecoverable() {
    let id = chunk_id('b');
    let c = mirror(&id, 4096);
    for pieces in [
        vec![
            primary(&id, "d0", S::Missing),
            replica(&id, "d1", S::Missing),
        ],
        vec![],
    ] {
        let got = repair_tasks(
            &c,
            &pieces,
            &all_healthy(),
            &candidates(&[("d9", "named:d9")], MIB),
        );
        assert_eq!(
            got,
            Err(ReplicationError::Unrecoverable {
                chunk_id: hex(&id),
                available: 0,
                needed: 1,
            }),
            "{pieces:?}"
        );
    }
}

#[test]
fn a_lost_copy_without_a_verified_reachable_source_waits() {
    let id = chunk_id('b');
    let c = mirror(&id, 4096);
    let cands = candidates(&[("d2", "named:d2")], MIB);

    // the surviving copy is on a silent member
    let silent = [
        primary(&id, "d0", S::Present),
        replica(&id, "d1", S::Missing),
    ];
    let map = health(&[("d0", MemberHealth::Offline)]);
    assert_eq!(
        repair_tasks(&c, &silent, &map, &cands),
        Err(ReplicationError::NoPieceSource {
            chunk_id: hex(&id),
            piece_index: 0,
        })
    );

    // the surviving copy was never verified
    let unverified = [
        primary(&id, "d0", S::Unverified),
        replica(&id, "d1", S::Missing),
    ];
    assert_eq!(
        repair_tasks(&c, &unverified, &all_healthy(), &cands),
        Err(ReplicationError::NoPieceSource {
            chunk_id: hex(&id),
            piece_index: 0,
        })
    );

    // both copies are stale: bytes exist, trust does not
    let stale = [primary(&id, "d0", S::Stale), replica(&id, "d1", S::Stale)];
    assert_eq!(
        repair_tasks(&c, &stale, &all_healthy(), &cands),
        Err(ReplicationError::NoPieceSource {
            chunk_id: hex(&id),
            piece_index: 0,
        })
    );
}

#[test]
fn a_stale_mirror_copy_is_rebuilt_from_the_verified_sibling() {
    let id = chunk_id('b');
    let c = mirror(&id, 4096);
    for state in [S::Stale, S::Unverified] {
        let pieces = [primary(&id, "d0", S::Present), replica(&id, "d1", state)];
        let cands = vec![
            candidate("d0", "named:d0", MemberHealth::Healthy, MIB),
            // holds the untrusted bytes: not a target, the old row is the one replaced
            candidate("d1", "named:d1", MemberHealth::Healthy, 100 * MIB),
            candidate("d2", "named:d2", MemberHealth::Healthy, MIB),
        ];
        let tasks = repair_tasks(&c, &pieces, &all_healthy(), &cands).unwrap();
        assert_eq!(tasks.len(), 1, "{state:?}");
        let task = &tasks[0];
        assert_eq!(task.role, PieceRole::Replica, "{state:?}");
        assert_eq!(task.target, mid("d2"), "{state:?}");
        assert_eq!(task.missing_member, Some(mid("d1")), "{state:?}");
        assert_eq!(task.source, vec![0], "{state:?}");
        assert_eq!(task.source_members, vec![mid("d0")], "{state:?}");
    }
}

#[test]
fn a_single_chunk_has_nothing_to_repair_while_a_copy_holds_bytes() {
    let id = chunk_id('a');
    let c = single(&id, 4096);
    let cands = candidates(&[("d1", "named:d1")], MIB);
    for state in [S::Present, S::Unverified, S::Stale] {
        let pieces = [primary(&id, "d0", state)];
        assert_eq!(
            repair_tasks(&c, &pieces, &all_healthy(), &cands),
            Ok(vec![]),
            "{state:?}"
        );
    }
    // offline but present: not lost, nothing to duplicate
    let pieces = [primary(&id, "d0", S::Present)];
    let map = health(&[("d0", MemberHealth::Offline)]);
    assert_eq!(repair_tasks(&c, &pieces, &map, &cands), Ok(vec![]));
}

#[test]
fn a_single_lost_copy_is_unrecoverable() {
    let id = chunk_id('a');
    let c = single(&id, 4096);
    for pieces in [vec![primary(&id, "d0", S::Missing)], vec![]] {
        assert_eq!(
            repair_tasks(&c, &pieces, &all_healthy(), &[]),
            Err(ReplicationError::Unrecoverable {
                chunk_id: hex(&id),
                available: 0,
                needed: 1,
            })
        );
    }
}

#[test]
fn no_candidate_at_all_is_unsatisfiable_with_the_numbers() {
    let id = chunk_id('b');
    let c = mirror(&id, 4096);
    let pieces = [
        primary(&id, "d0", S::Present),
        replica(&id, "d1", S::Missing),
    ];
    assert_eq!(
        repair_tasks(&c, &pieces, &all_healthy(), &[]),
        Err(ReplicationError::PieceUnsatisfiable {
            chunk_id: hex(&id),
            piece_index: 0,
            // no candidates means no member to resolve a domain from either
            domains_used: 0,
            domains_free: 0,
            candidates: 0,
        })
    );
}

#[test]
fn candidates_only_in_held_domains_or_without_room_are_unsatisfiable() {
    let id = chunk_id('b');
    let c = mirror(&id, 4096);
    let pieces = [
        primary(&id, "d0", S::Present),
        replica(&id, "d1", S::Missing),
    ];
    // same domain as the survivor, tiny room, ineligible health: none can take it
    let cands = vec![
        candidate("d0", "named:d0", MemberHealth::Healthy, MIB),
        candidate("d2", "named:d0", MemberHealth::Healthy, 100 * MIB),
        candidate("d3", "named:d3", MemberHealth::Healthy, 100),
        candidate("d4", "named:d4", MemberHealth::Offline, 100 * MIB),
    ];
    assert_eq!(
        repair_tasks(&c, &pieces, &all_healthy(), &cands),
        Err(ReplicationError::PieceUnsatisfiable {
            chunk_id: hex(&id),
            piece_index: 0,
            domains_used: 1,
            // d3 sits in a free domain but has 100 bytes of room for 4096
            domains_free: 1,
            candidates: 4,
        })
    );
}

#[test]
fn rows_of_another_chunk_are_ignored_by_repair() {
    let id = chunk_id('b');
    let other = chunk_id('c');
    let c = mirror(&id, 4096);
    let pieces = [
        primary(&id, "d0", S::Present),
        replica(&id, "d1", S::Present),
        primary(&other, "d2", S::Missing),
        primary(&other, "d3", S::Missing),
    ];
    let cands = candidates(&[("d4", "named:d4")], MIB);
    assert_eq!(
        repair_tasks(&c, &pieces, &all_healthy(), &cands),
        Ok(vec![])
    );
}

#[test]
fn a_huge_chunk_size_does_not_overflow_the_byte_count() {
    let id = chunk_id('b');
    // build the row by hand: the fixture sizes block digests from the length
    let c = s3drive_catalog::pool::ChunkRow {
        size: u64::MAX,
        ..mirror(&id, 4096)
    };
    let pieces = [primary(&id, "d0", S::Present)];
    let cands = vec![candidate("d1", "named:d1", MemberHealth::Healthy, u64::MAX)];
    let tasks = repair_tasks(&c, &pieces, &all_healthy(), &cands).unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].bytes, u64::MAX);
}
