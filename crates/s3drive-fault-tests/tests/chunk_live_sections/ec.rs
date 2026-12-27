use crate::chunk_live_support::*;
use crate::*;

use std::collections::BTreeSet;

use s3drive_capacity::shard_size_for;
use s3drive_catalog::pool::model::{ChunkEncoding as CatalogEncoding, PieceState};
use s3drive_core::ByteRange;
use s3drive_manifest::Protection;
use s3drive_storage::StorageError;

// ---------------------------------------------------------------------------
// (b) ec-4-2 over six prefix members: healthy read and degraded reconstruction
// ---------------------------------------------------------------------------

#[tokio::test]
async fn ec42_six_prefix_members_reads_healthy_and_reconstructs_degraded() {
    let Some(env) = LiveEnv::load() else {
        return;
    };
    let members = [
        ("m0", "d0"),
        ("m1", "d1"),
        ("m2", "d2"),
        ("m3", "d3"),
        ("m4", "d4"),
        ("m5", "d5"),
    ];
    let mut world =
        LiveWorld::open(env, "ec42-six", &members, policy(Protection::Ec42), None).await;
    const KEY: &str = "ec/file.bin";
    let len = CHUNK + 7;
    let data = content(0xEC, len);
    let put = world.put_new(KEY, data.clone()).await;
    assert_eq!(put.size, len as u64);
    assert_revision_generation(&put.revision, 1);

    let refs = world.refs(KEY, 1);
    assert_eq!(refs.len(), 2, "4 MiB + 7 bytes is two chunks");
    let shard_0 = u64::from(shard_size_for(CHUNK as u64));
    let shard_1 = u64::from(shard_size_for(7));
    assert_eq!(shard_1, 2, "a 7-byte chunk pads to a 2-byte even shard");
    for reference in &refs {
        let chunk = world.chunk(reference.chunk_id.as_str()).unwrap();
        assert!(chunk.ready);
        assert_eq!(chunk.encoding, CatalogEncoding::Ec42);
        let pieces = world.pieces_of(reference.chunk_id.as_str());
        assert_eq!(pieces.len(), 6, "ec-4-2 stores six shards per chunk");
        let mut piece_members = BTreeSet::new();
        for (shard, piece) in pieces.iter().enumerate() {
            assert_eq!(piece.piece_index as usize, shard);
            assert_eq!(piece.state, PieceState::Present);
            assert_eq!(
                piece.physical_key,
                ec_piece_key(reference.chunk_id.as_str(), shard as u8)
            );
            piece_members.insert(piece.member_id.clone());
        }
        assert_eq!(
            piece_members.len(),
            6,
            "each shard sits on a distinct member/domain"
        );
    }
    for (name, _) in members {
        assert_eq!(
            world.data_count(name).await,
            2,
            "member {name} holds one shard of each of the two chunks"
        );
        assert_eq!(world.indexed_used(name), shard_0 + shard_1);
    }

    // healthy systematic read + a range crossing the chunk boundary
    assert_eq!(world.get_full(KEY).await.unwrap(), data);
    let offset = (CHUNK - 100) as u64;
    let cross = world
        .get_range(KEY, ByteRange::from_start_len(offset, 300).unwrap())
        .await
        .unwrap();
    assert_eq!(
        &cross.data[..],
        &data[offset as usize..offset as usize + 300]
    );

    // Lose data shard 0 of chunk 0 physically; a fresh store (empty block
    // cache) must reconstruct from the remaining five shards.
    let chunk0 = refs[0].chunk_id.as_str().to_owned();
    let shard_piece = |pieces: Vec<s3drive_catalog::pool::PieceRow>, index: u8| {
        pieces
            .into_iter()
            .find(|piece| piece.piece_index == index)
            .unwrap_or_else(|| panic!("chunk 0 has shard {index}"))
    };
    let lost0 = shard_piece(world.pieces_of(&chunk0), 0);
    world
        .remove_member_object(&lost0.member_id, &lost0.physical_key)
        .await;
    world.remount();
    assert_eq!(
        world.get_full(KEY).await.unwrap(),
        data,
        "one lost shard must reconstruct from the remaining five"
    );
    println!(
        "LIVE ec42: degraded read with shard 0 of chunk 0 removed on member {} succeeded",
        lost0.member_id
    );

    // Lose data shard 1 too: four shards remain (2 data + 2 parity), still enough.
    let lost1 = shard_piece(world.pieces_of(&chunk0), 1);
    world
        .remove_member_object(&lost1.member_id, &lost1.physical_key)
        .await;
    world.remount();
    assert_eq!(
        world.get_full(KEY).await.unwrap(),
        data,
        "two lost shards must still reconstruct from four"
    );

    // A third missing shard leaves three: unrecoverable, refused loudly.
    let lost2 = shard_piece(world.pieces_of(&chunk0), 2);
    world
        .remove_member_object(&lost2.member_id, &lost2.physical_key)
        .await;
    world.remount();
    match world.get_full(KEY).await {
        Err(StorageError::Unavailable { .. }) => {}
        other => panic!("three missing shards must be an Unavailable refusal, got {other:?}"),
    }
    println!(
        "LIVE ec42: 3 of 6 shards gone -> Unavailable (no silent success; domains d0..d5 are \
         declared named labels on the same endpoint/bucket)"
    );
    world.cleanup().await;
}
