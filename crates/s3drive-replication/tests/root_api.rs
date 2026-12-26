//! The design-named root paths of the piece API still resolve: `status_of`,
//! `read_order`, `repair_tasks` and `ec_status` are re-exported at the crate
//! root next to the `pieces`/`ec` modules the store and the CLI import from.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use s3drive_catalog::pool::{PieceState as S, PieceState};
use s3drive_replication::{
    DomainReport, EcStatus, MemberHealthMap, PieceStatus, RepairTask, domain_report, ec_status,
    read_order, repair_tasks, status_of,
};

use support::*;

#[test]
fn root_paths_answer_piece_questions() {
    let id = chunk_id('e');
    let chunk = mirror(&id, 64);
    let pieces = [
        primary(&id, "d0", S::Present),
        replica(&id, "d1", S::Missing),
    ];
    let health = all_healthy();

    let status: PieceStatus = status_of(&chunk, &pieces, &health);
    assert_eq!(status.pieces_expected, 2);
    assert_eq!(status.pieces_present, 1);
    assert!(status.degraded);
    assert!(status.readable);

    let order: Vec<usize> = read_order(&pieces, &health, &|_| None);
    assert_eq!(
        order,
        vec![0],
        "the missing replica is not a read candidate"
    );

    let cands = candidates(
        &[("d0", "named:d0"), ("d1", "named:d1"), ("d2", "named:d2")],
        MIB,
    );
    let report: DomainReport = domain_report(&pieces, &cands);
    assert_eq!(report.held.len(), 1);
    assert_eq!(report.lost.len(), 1);

    let tasks: Vec<RepairTask> = repair_tasks(&chunk, &pieces, &health, &cands).unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(
        tasks[0].target.as_str(),
        "d1",
        "regrow in the lost member's domain"
    );
    assert_eq!(tasks[0].source, vec![0]);
}

#[test]
fn root_ec_status_reads_the_six_shards() {
    let id = chunk_id('e');
    let rows = shards(&id, |index| {
        if index < 4 {
            PieceState::Present
        } else {
            S::Missing
        }
    });
    let health: MemberHealthMap = all_healthy();
    let status: EcStatus = ec_status(&rows, &health);
    assert_eq!(status.present, 4);
    assert!(status.readable);
    assert!(status.repair_needed);
    assert_eq!(status.missing.map(u8::from), [0, 0, 0, 0, 1, 1]);
}
