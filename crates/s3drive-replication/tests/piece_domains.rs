//! `pieces::domain_report`: which failure domains a chunk's pieces hold, and
//! which domains lost their piece.
//!
//! A domain is resolved through the candidate list (the catalog row carries a
//! member, not a domain), so a member the caller never offered is skipped and
//! a domain counts once however many pieces sit in it.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use s3drive_catalog::pool::PieceState as S;
use s3drive_pool::FailureDomain;
use s3drive_replication::pieces::{DomainReport, domain_report};

use support::*;

fn domain(label: &str) -> FailureDomain {
    FailureDomain::parse(&format!("named:{label}")).unwrap()
}

#[test]
fn domain_report_splits_held_domains_from_lost_ones() {
    let id = chunk_id('b');
    let pieces = [
        primary(&id, "d0", S::Present),
        replica(&id, "d1", S::Missing),
        primary(&id, "d2", S::Stale),
    ];
    let cands = candidates(
        &[
            ("d0", "named:d0"),
            ("d1", "named:d1"),
            ("d2", "named:d2"),
            ("d3", "named:d3"),
        ],
        MIB,
    );
    assert_eq!(
        domain_report(&pieces, &cands),
        DomainReport {
            held: vec![domain("d0"), domain("d2")],
            lost: vec![domain("d1")],
        },
        "d1 lost its piece; a stale piece still holds bytes"
    );

    let pieces = [
        primary(&id, "d0", S::Present),
        replica(&id, "d1", S::Missing),
    ];
    assert_eq!(
        domain_report(&pieces, &cands),
        DomainReport {
            held: vec![domain("d0")],
            lost: vec![domain("d1")],
        }
    );
}

#[test]
fn domain_report_skips_members_it_cannot_place_in_a_domain() {
    let id = chunk_id('b');
    let pieces = [
        primary(&id, "ghost", S::Present),
        replica(&id, "d1", S::Missing),
        primary(&id, "d0", S::Unverified),
    ];
    let cands = candidates(&[("d0", "named:d0")], MIB);
    assert_eq!(
        domain_report(&pieces, &cands),
        DomainReport {
            held: vec![domain("d0")],
            lost: vec![],
        },
        "a member nobody offered has no known domain"
    );
    assert_eq!(
        domain_report(&[], &cands),
        DomainReport {
            held: vec![],
            lost: vec![],
        }
    );
}

#[test]
fn domain_report_orders_domains_deterministically() {
    let id = chunk_id('b');
    let pieces = [
        primary(&id, "d2", S::Present),
        replica(&id, "d0", S::Present),
    ];
    let cands = candidates(
        &[("d0", "named:b"), ("d2", "named:a"), ("d3", "named:a")],
        MIB,
    );
    let got = domain_report(&pieces, &cands);
    assert_eq!(got, domain_report(&pieces, &cands));
    assert_eq!(
        got.held,
        vec![domain("a"), domain("b")],
        "one entry per domain"
    );
}

#[test]
fn role_does_not_matter_for_domains_only_state_does() {
    let id = chunk_id('b');
    // a shard row and a replica row: whatever the role, held vs lost is state
    let pieces = [
        s3drive_catalog::pool::PieceRow {
            piece_index: 3,
            ..shard(&id, 3, "d3", S::Present)
        },
        replica(&id, "d1", S::Missing),
    ];
    let cands = candidates(&[("d3", "named:d3"), ("d1", "named:d1")], MIB);
    assert_eq!(
        domain_report(&pieces, &cands),
        DomainReport {
            held: vec![domain("d3")],
            lost: vec![domain("d1")],
        }
    );
}
