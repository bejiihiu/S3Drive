//! Happy paths and placement/admission/geometry refusals of the piece writer
//! against a real catalog, the real fleet/placement engine and fake member
//! stores.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::clone_on_copy)]

mod piece_write_support;

use s3drive_capacity::CapacityError;
use s3drive_catalog::pool::{ChunkEncoding as CatEncoding, PieceState as CatPieceState};
use s3drive_chunk::{
    ChunkError, ChunkPolicy, ChunkWrite, ChunkWriteState, PieceWriteError, Protection,
    compute_chunk_digests, member_endpoint_fingerprint, piece_checksum, piece_key_digest,
};
use s3drive_pool::{Filter, MemberHealth, PieceRole, PlacementError};
use tokio_util::sync::CancellationToken;

use piece_write_support::{Fixture, MemberPlan, NOW, ec_key, manifest_id, member, raw_key};

fn fresh() -> CancellationToken {
    CancellationToken::new()
}

fn parse_member_name(member: &s3drive_pool::MemberId) -> &str {
    member.as_str()
}

#[tokio::test]
async fn raw_single_writes_one_verified_piece() {
    let fixture = Fixture::new("pw-raw-single", &[("a", "da"), ("b", "db")]);
    let id = manifest_id(0x11, 1);
    let content = b"hello chunk";
    let digests = compute_chunk_digests(content).unwrap();

    let written = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), content, Protection::Single),
            NOW,
            &fresh(),
        )
        .await
        .unwrap();

    assert_eq!(written.state, ChunkWriteState::Written);
    assert!(written.ready);
    assert_eq!(written.chunk_id, id);
    assert_eq!(written.size, content.len() as u64);
    assert_eq!(written.checksum, digests.checksum_wire);
    assert_eq!(written.blocks_digest, digests.blocks_digest);
    assert_eq!(written.block_digests, digests.block_digests);
    assert_eq!(written.encoding, s3drive_manifest::ChunkEncoding::Raw);
    assert_eq!(written.copies, 1);
    assert_eq!(written.bytes, content.len() as u64);
    assert_eq!(written.pieces.len(), 1);

    let piece = &written.pieces[0];
    let name = parse_member_name(&piece.member);
    assert_eq!(piece.piece_index, 0);
    assert_eq!(piece.role, PieceRole::Primary);
    assert_eq!(piece.physical_key, raw_key(&id));
    assert_eq!(
        piece.key_digest,
        piece_key_digest(fixture.spec(name), fixture.pool.id.as_str(), &id, None)
    );
    assert_eq!(
        piece.endpoint_fingerprint,
        member_endpoint_fingerprint(fixture.spec(name))
    );
    assert_eq!(piece.checksum, digests.checksum_wire);
    assert_eq!(piece.bytes, content.len() as u64);
    assert_eq!(piece.state, CatPieceState::Present);
    assert_eq!(piece.verified_at_ms, Some(NOW));
    assert!(!piece.adopted);
    assert!(piece.etag.is_some());
    assert_eq!(
        fixture.member_object(name, &piece.physical_key).as_deref(),
        Some(content.as_slice())
    );

    let row = fixture.chunk_row(&id).expect("chunk row must exist");
    assert!(row.ready);
    assert_eq!(row.size, content.len() as u64);
    assert_eq!(row.encoding, CatEncoding::Raw);
    assert_eq!(row.copies, 1);
    assert_eq!(row.checksum.to_core().unwrap(), digests.checksum_wire);
    assert_eq!(row.block_digests.len(), digests.block_digests.len() * 32);

    let rows = fixture.pieces(&id);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].state, CatPieceState::Present);
    assert_eq!(rows[0].member_etag, piece.etag);
    assert_eq!(rows[0].member_size, Some(content.len() as u64));
    assert_eq!(rows[0].key_digest, piece.key_digest);
    assert_eq!(rows[0].endpoint_fingerprint, piece.endpoint_fingerprint);
    assert_eq!(rows[0].verified_at_ms, Some(NOW));

    assert_eq!(fixture.indexed_used(name), content.len() as u64);
    assert_eq!(fixture.total_reservations(), 0);
    assert_eq!(fixture.reservations_for(&id), 0);

    let intents = fixture.intents(&id);
    assert_eq!(intents.len(), 1);
    assert_eq!(intents[0].state.as_str(), "committed");
    assert_eq!(intents[0].op.as_str(), "write_piece");
    assert_eq!(intents[0].dst_member.as_deref(), Some(name));
    assert_eq!(
        intents[0].dst_physical.as_deref(),
        Some(piece.physical_key.as_str())
    );
    assert_eq!(intents[0].bytes, content.len() as u64);
    assert_eq!(
        intents[0].checksum.to_core().unwrap(),
        digests.checksum_wire
    );
    assert!(fixture.open_intents(&id).is_empty());
}

#[tokio::test]
async fn mirror_writes_two_pieces_in_distinct_domains() {
    let fixture = Fixture::new("pw-mirror", &[("a", "da"), ("b", "db"), ("c", "dc")]);
    let id = manifest_id(0x22, 2);
    let content = vec![0xAB; 300];
    let digests = compute_chunk_digests(&content).unwrap();

    let written = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), &content, Protection::Mirror2),
            NOW,
            &fresh(),
        )
        .await
        .unwrap();

    assert_eq!(written.encoding, s3drive_manifest::ChunkEncoding::Raw);
    assert_eq!(written.copies, 2);
    assert_eq!(written.bytes, 600);
    assert_eq!(written.pieces.len(), 2);
    assert_eq!(written.pieces[0].role, PieceRole::Primary);
    assert_eq!(written.pieces[1].role, PieceRole::Replica);
    assert_eq!(written.pieces[0].piece_index, 0);
    assert_eq!(written.pieces[1].piece_index, 0);
    assert_eq!(written.pieces[0].physical_key, raw_key(&id));
    assert_eq!(written.pieces[1].physical_key, raw_key(&id));
    assert_ne!(written.pieces[0].member, written.pieces[1].member);

    let domain_a = fixture
        .spec(parse_member_name(&written.pieces[0].member))
        .failure_domain_key();
    let domain_b = fixture
        .spec(parse_member_name(&written.pieces[1].member))
        .failure_domain_key();
    assert_ne!(domain_a, domain_b);

    for piece in &written.pieces {
        let name = parse_member_name(&piece.member);
        assert_eq!(piece.checksum, digests.checksum_wire);
        assert_eq!(piece.bytes, content.len() as u64);
        assert_eq!(piece.state, CatPieceState::Present);
        assert_eq!(
            fixture.member_object(name, &piece.physical_key),
            Some(content.clone())
        );
        assert_eq!(fixture.indexed_used(name), content.len() as u64);
    }

    let row = fixture.chunk_row(&id).unwrap();
    assert!(row.ready);
    assert_eq!(row.copies, 2);
    assert_eq!(fixture.pieces(&id).len(), 2);
    assert_eq!(fixture.intents(&id).len(), 2);
    assert!(fixture.open_intents(&id).is_empty());
    assert_eq!(fixture.total_reservations(), 0);
}

#[tokio::test]
async fn ec_writes_six_shards_in_six_domains_and_reconstructs() {
    let fixture = Fixture::with_plans(
        "pw-ec",
        vec![
            MemberPlan::new("a", "da"),
            MemberPlan::new("b", "db"),
            MemberPlan::new("c", "dc"),
            MemberPlan::new("d", "dd"),
            MemberPlan::new("e", "de"),
            MemberPlan::new("f", "df"),
        ],
    );
    let id = manifest_id(0x33, 3);
    // 13 bytes: ceil(13/4) = 4, already even -> shard size 4, 6*4 = 24 stored
    let content: Vec<u8> = (0..13).collect();
    let set = s3drive_erasure::encode(&content).unwrap();

    let written = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), &content, Protection::Ec42),
            NOW,
            &fresh(),
        )
        .await
        .unwrap();

    assert_eq!(written.encoding, s3drive_manifest::ChunkEncoding::Ec42);
    assert_eq!(written.copies, 1);
    assert_eq!(written.pieces.len(), 6);
    assert_eq!(written.bytes, 24);
    assert!(written.ready);

    let mut members = std::collections::BTreeSet::new();
    let mut domains = std::collections::BTreeSet::new();
    for (index, piece) in written.pieces.iter().enumerate() {
        let shard = u8::try_from(index).unwrap();
        assert_eq!(piece.piece_index, shard);
        assert_eq!(piece.role, PieceRole::Shard);
        assert_eq!(piece.physical_key, ec_key(&id, shard));
        assert_eq!(piece.bytes, 4);
        assert_eq!(piece.checksum, piece_checksum(&set.shards[index]).unwrap());
        let name = parse_member_name(&piece.member);
        assert_eq!(
            piece.key_digest,
            piece_key_digest(
                fixture.spec(name),
                fixture.pool.id.as_str(),
                &id,
                Some(shard)
            )
        );
        assert_eq!(
            fixture.member_object(name, &piece.physical_key).as_deref(),
            Some(set.shards[index].as_slice())
        );
        assert_eq!(fixture.indexed_used(name), 4);
        members.insert(piece.member.clone());
        domains.insert(fixture.spec(name).failure_domain_key());
    }
    assert_eq!(members.len(), 6, "six shards on six members");
    assert_eq!(domains.len(), 6, "six distinct failure domains");

    // any four shards reconstruct the content
    let get = |shard: usize| -> Vec<u8> {
        let piece = &written.pieces[shard];
        fixture
            .member_object(parse_member_name(&piece.member), &piece.physical_key)
            .unwrap()
    };
    let s0 = get(0);
    let s1 = get(1);
    let s4 = get(4);
    let s5 = get(5);
    let restored = s3drive_erasure::reconstruct(
        &[
            (0, s0.as_slice()),
            (1, s1.as_slice()),
            (4, s4.as_slice()),
            (5, s5.as_slice()),
        ],
        content.len() as u32,
    )
    .unwrap();
    assert_eq!(restored, content);

    let row = fixture.chunk_row(&id).unwrap();
    assert!(row.ready);
    assert_eq!(row.encoding, CatEncoding::Ec42);
    assert_eq!(row.copies, 1);
    assert_eq!(fixture.pieces(&id).len(), 6);
    assert_eq!(fixture.intents(&id).len(), 6);
    assert!(fixture.open_intents(&id).is_empty());
    assert_eq!(fixture.total_reservations(), 0);
}

#[tokio::test]
async fn ec_with_five_domains_is_refused_and_writes_nothing() {
    let fixture = Fixture::with_plans(
        "pw-ec-five",
        vec![
            MemberPlan::new("a", "da"),
            MemberPlan::new("b", "db"),
            MemberPlan::new("c", "dc"),
            MemberPlan::new("d", "dd"),
            MemberPlan::new("e", "de"),
        ],
    );
    let id = manifest_id(0x44, 4);
    let content = vec![1u8; 64];
    let error = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), &content, Protection::Ec42),
            NOW,
            &fresh(),
        )
        .await
        .unwrap_err();
    match error {
        PieceWriteError::Placement(PlacementError::NoCandidate { reason, considered }) => {
            assert_eq!(considered, 5);
            assert!(
                reason.contains(Filter::DomainExcluded),
                "the sixth shard must be refused by DomainExcluded: {reason}"
            );
        }
        other => panic!("expected NoCandidate, got {other}"),
    }
    assert!(fixture.chunk_row(&id).is_none());
    assert!(fixture.intents(&id).is_empty());
    assert_eq!(fixture.total_reservations(), 0);
    assert_eq!(fixture.total_objects(), 0);
}

#[tokio::test]
async fn mirror_with_one_member_has_no_replica_candidate() {
    let fixture = Fixture::new("pw-mirror-one", &[("a", "da")]);
    let id = manifest_id(0x55, 5);
    let content = b"mirror needs two domains";
    let error = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), content, Protection::Mirror2),
            NOW,
            &fresh(),
        )
        .await
        .unwrap_err();
    match error {
        PieceWriteError::Placement(PlacementError::NoCandidate { reason, .. }) => {
            assert!(
                reason.contains(Filter::DomainExcluded),
                "the replica must be refused by DomainExcluded: {reason}"
            );
        }
        other => panic!("expected NoCandidate, got {other}"),
    }
    assert!(fixture.chunk_row(&id).is_none());
    assert_eq!(fixture.total_reservations(), 0);
    assert_eq!(fixture.total_objects(), 0);
}

#[tokio::test]
async fn an_offline_member_is_skipped_and_only_that_member() {
    let fixture = Fixture::new("pw-offline", &[("a", "da"), ("b", "db")]);
    fixture
        .fleet
        .member(&member("a"))
        .unwrap()
        .set_health(MemberHealth::Offline);
    let id = manifest_id(0x66, 6);
    let content = b"write to the live member";
    let written = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), content, Protection::Single),
            NOW,
            &fresh(),
        )
        .await
        .unwrap();
    assert_eq!(written.pieces[0].member, member("b"));
    assert_eq!(fixture.member_object_count("a"), 0);
    assert_eq!(
        fixture.member_object("b", &raw_key(&id)).as_deref(),
        Some(content.as_slice())
    );

    // mirror with one member offline: the live domain is used by the primary
    // and the offline one is filtered out with no other domain left.
    fixture
        .fleet
        .member(&member("b"))
        .unwrap()
        .set_health(MemberHealth::Offline);
    let id2 = manifest_id(0x67, 7);
    let error = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id2.clone(), content, Protection::Mirror2),
            NOW,
            &fresh(),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        PieceWriteError::Placement(PlacementError::NoCandidate { .. })
    ));
    assert!(fixture.chunk_row(&id2).is_none());
}

#[tokio::test]
async fn admission_refuses_a_piece_over_the_pool_object_ceiling() {
    let limits = s3drive_capacity::PoolLimits::default().with_max_object_bytes(4);
    let fixture = Fixture::with_limits(
        "pw-admission",
        vec![MemberPlan::new("a", "da")],
        ChunkPolicy::default(),
        limits,
    );
    let id = manifest_id(0x77, 8);
    let content = b"ten bytes!";
    let error = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), content, Protection::Single),
            NOW,
            &fresh(),
        )
        .await
        .unwrap_err();
    match error {
        PieceWriteError::Capacity(CapacityError::ObjectTooLarge {
            bytes,
            max_object_bytes,
        }) => {
            assert_eq!(bytes, 10);
            assert_eq!(max_object_bytes, 4);
        }
        other => panic!("expected ObjectTooLarge, got {other}"),
    }
    assert!(fixture.chunk_row(&id).is_none());
    assert!(fixture.intents(&id).is_empty());
    assert_eq!(fixture.total_reservations(), 0);
    assert_eq!(fixture.member_object_count("a"), 0);
}

#[tokio::test]
async fn geometry_refusals_write_nothing() {
    let fixture = Fixture::with_policy(
        "pw-geometry",
        vec![MemberPlan::new("a", "da")],
        ChunkPolicy {
            chunk_size: 4 * 1024 * 1024,
            ..ChunkPolicy::default()
        },
    );
    let id = manifest_id(0x88, 9);

    let empty = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), b"", Protection::Single),
            NOW,
            &fresh(),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        empty,
        PieceWriteError::Chunk(ChunkError::Chunking(_))
    ));

    let oversized = vec![0u8; 4 * 1024 * 1024 + 1];
    let too_big = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), &oversized, Protection::Single),
            NOW,
            &fresh(),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        too_big,
        PieceWriteError::Chunk(ChunkError::Chunking(_))
    ));

    assert!(fixture.chunk_row(&id).is_none());
    assert_eq!(fixture.total_reservations(), 0);
    assert_eq!(fixture.member_requests("a"), 0);
}
