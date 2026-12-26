//! The member registry on the chunk schema: `sync_members` writes the members
//! table, health is only moved by `set_health`, and a member that still holds
//! pieces or work in flight is never detached.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use rusqlite::params;
use s3drive_catalog::pool::{CatalogError, MemberWork, PoolCatalog, PoolMeta, SyncReport};
use s3drive_pool::{
    Endpoint, HostPolicy, MemberHealth, MemberId, MemberSet, MemberSpec, ProviderKind,
};

const CHUNK: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

fn members(ids: &[(&str, &str)]) -> MemberSet {
    let mut specs = Vec::new();
    for (id, bucket) in ids {
        let endpoint = Endpoint::parse_strict(&format!("https://{id}.example")).unwrap();
        let mut builder = MemberSpec::builder(
            MemberId::new(*id).unwrap(),
            ProviderKind::S3,
            endpoint,
            HostPolicy::strict(),
            "eu-west-1",
            *bucket,
        );
        builder.spec_mut().prefix = format!("data/{id}/");
        specs.push(builder.build().unwrap());
    }
    MemberSet::new(specs).unwrap()
}

fn catalog() -> PoolCatalog {
    PoolCatalog::open_in_memory(PoolMeta::new("test-pool"), 1_000).unwrap()
}

/// One chunk row and one piece on `member`, written straight into the tables.
fn give_piece(catalog: &mut PoolCatalog, member: &str) {
    catalog
        .write::<(), rusqlite::Error>(|tx| {
            tx.execute(
                "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size,
                     block_digests, ready, created_at_ms)
                 VALUES (?1, 4, 'sha256:AAAA', 'raw', 1, 1048576, zeroblob(32), 1, 10)",
                params![CHUNK],
            )?;
            tx.execute(
                "INSERT INTO chunk_pieces(chunk_id, piece_index, role, member_id, physical_key,
                     key_digest, endpoint_fingerprint, checksum, state, written_at_ms)
                 VALUES (?1, 0, 'primary', ?2, 's3drive/chunks/r/aa/x', 'blake3:cc',
                     'sha256:dd', 'sha256:AAAA', 'present', 10)",
                params![CHUNK, member],
            )?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn sync_inserts_updates_and_is_idempotent() {
    let mut catalog = catalog();
    let set = members(&[("aws", "aws-bucket"), ("r2", "r2-bucket")]);
    let first = catalog.sync_members(&set, 1_100).unwrap();
    assert_eq!(
        first,
        SyncReport {
            inserted: 2,
            updated: 0,
            detached: 0,
            unchanged: 0
        }
    );
    let again = catalog.sync_members(&set, 1_200).unwrap();
    assert_eq!(again.inserted, 0);
    assert_eq!(again.updated, 0);
    assert_eq!(again.unchanged, 2);
    assert!(!again.changed());

    let rows = catalog.members().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].id, "aws");
    assert_eq!(rows[0].mode, "managed");
    assert_eq!(rows[0].health, "healthy");
    assert_eq!(rows[0].lifecycle, "attached");
    assert_eq!(rows[0].added_at_ms, 1_100);
    assert!(catalog.member("aws").unwrap().is_some());
    assert!(catalog.member("nobody").unwrap().is_none());
}

#[test]
fn set_health_moves_once_and_refuses_an_unknown_member() {
    let mut catalog = catalog();
    catalog
        .sync_members(&members(&[("aws", "aws-bucket")]), 1_100)
        .unwrap();
    let change = catalog
        .set_health("aws", MemberHealth::Offline, 2_000)
        .unwrap();
    assert_eq!(change.previous, MemberHealth::Healthy);
    assert_eq!(change.current, MemberHealth::Offline);
    assert!(change.changed);
    let same = catalog
        .set_health("aws", MemberHealth::Offline, 3_000)
        .unwrap();
    assert!(!same.changed);
    assert_eq!(catalog.member("aws").unwrap().unwrap().health, "offline");
    let refused = catalog
        .set_health("ghost", MemberHealth::Healthy, 3_000)
        .unwrap_err();
    assert!(
        matches!(refused, CatalogError::UnknownMember { .. }),
        "{refused}"
    );
}

#[test]
fn a_member_holding_pieces_is_never_detached() {
    let mut catalog = catalog();
    catalog
        .sync_members(
            &members(&[("aws", "aws-bucket"), ("r2", "r2-bucket")]),
            1_100,
        )
        .unwrap();
    give_piece(&mut catalog, "aws");

    let error = catalog
        .sync_members(&members(&[("r2", "r2-bucket")]), 1_500)
        .unwrap_err();
    match error {
        CatalogError::MemberStillHoldsData { member, pieces } => {
            assert_eq!(member, "aws");
            assert_eq!(pieces, 1);
        }
        other => panic!("expected MemberStillHoldsData, got {other}"),
    }
    // nothing moved: aws is still attached
    assert_eq!(
        catalog.member("aws").unwrap().unwrap().lifecycle,
        "attached"
    );

    // an empty member detaches cleanly
    catalog
        .sync_members(&members(&[("aws", "aws-bucket")]), 1_600)
        .unwrap();
    let row = catalog.member("r2").unwrap().unwrap();
    assert_eq!(row.lifecycle, "detached");
    assert_eq!(row.detached_at_ms, Some(1_600));
}

#[test]
fn strict_sync_refuses_work_in_flight_before_detaching() {
    let mut catalog = catalog();
    catalog
        .sync_members(
            &members(&[("aws", "aws-bucket"), ("r2", "r2-bucket")]),
            1_100,
        )
        .unwrap();
    catalog
        .write::<(), rusqlite::Error>(|tx| {
            tx.execute(
                "INSERT INTO reservations(id, member_id, chunk_id, piece_index, seq, bytes,
                     created_at_ms, touched_at_ms)
                 VALUES ('res-1', 'aws', ?1, 0, NULL, 4, 10, 10)",
                params![CHUNK],
            )?;
            Ok(())
        })
        .unwrap();

    let work = catalog.member_work("aws").unwrap();
    assert_eq!(
        work,
        MemberWork {
            pieces: 0,
            open_journal: 0,
            reservations: 1
        }
    );
    assert!(work.any());
    assert!(work.describe().contains("reservation"));

    let refused = catalog
        .sync_members_bumping(&members(&[("r2", "r2-bucket")]), 1_500, true)
        .unwrap_err();
    match refused {
        CatalogError::MemberStillBusy { member, what } => {
            assert_eq!(member, "aws");
            assert!(what.contains("reservation"), "{what}");
        }
        other => panic!("expected MemberStillBusy, got {other}"),
    }
    // the epoch did not move with the refused sync
    assert_eq!(catalog.pool_state().unwrap().membership_epoch, 1);

    let bumped = catalog
        .sync_members_bumping(
            &members(&[("aws", "aws-bucket"), ("r2", "r2-bucket")]),
            1_700,
            true,
        )
        .unwrap();
    assert_eq!(bumped.epoch, 2);
    assert!(!bumped.report.changed());
}
