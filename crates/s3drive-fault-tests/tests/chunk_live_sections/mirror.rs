use crate::chunk_live_support::*;
use crate::*;

use std::collections::BTreeSet;

use s3drive_catalog::pool::model::PieceState;
use s3drive_core::ByteRange;
use s3drive_manifest::Protection;

// ---------------------------------------------------------------------------
// (a2) mirror-2 over two prefix members: replica fallback after a lost copy
// ---------------------------------------------------------------------------

#[tokio::test]
async fn mirror_two_prefix_members_serves_the_surviving_replica() {
    let Some(env) = LiveEnv::load() else {
        return;
    };
    let mut world = LiveWorld::open(
        env,
        "mirror-two",
        &[("m0", "d0"), ("m1", "d1")],
        policy(Protection::Mirror2),
        None,
    )
    .await;
    const KEY: &str = "mirror/file.bin";
    let len = CHUNK + 500;
    let data = content(2, len);
    let put = world.put_new(KEY, data.clone()).await;
    assert_eq!(put.size, len as u64);
    assert_revision_generation(&put.revision, 1);

    let refs = world.refs(KEY, 1);
    assert_eq!(refs.len(), 2, "4 MiB + 500 bytes is two chunks");
    let mut expected_keys = Vec::new();
    for reference in &refs {
        let pieces = world.pieces_of(reference.chunk_id.as_str());
        assert_eq!(pieces.len(), 2, "mirror-2 has a primary and a replica");
        let members: BTreeSet<String> = pieces.iter().map(|p| p.member_id.clone()).collect();
        assert_eq!(members.len(), 2, "primary and replica are on two members");
        for piece in &pieces {
            assert_eq!(piece.state, PieceState::Present);
            assert_eq!(
                piece.physical_key,
                raw_piece_key(reference.chunk_id.as_str())
            );
        }
        expected_keys.push(raw_piece_key(reference.chunk_id.as_str()));
    }
    expected_keys.sort();
    for member in ["m0", "m1"] {
        assert_eq!(
            world.data_keys(member).await,
            expected_keys,
            "member {member} holds a copy of every raw chunk"
        );
        assert_eq!(
            world.indexed_used(member),
            len as u64,
            "each member carries the full raw bytes in the ledger"
        );
    }

    assert_eq!(world.get_full(KEY).await.unwrap(), data);
    let offset = (CHUNK - 100) as u64;
    let cross = world
        .get_range(KEY, ByteRange::from_start_len(offset, 400).unwrap())
        .await
        .unwrap();
    assert_eq!(
        &cross.data[..],
        &data[offset as usize..offset as usize + 400]
    );

    // Physically lose chunk 0's copy on m0, then remount so the block cache is
    // empty and the read must reach the surviving replica on m1.
    let chunk0 = refs[0].chunk_id.as_str().to_owned();
    let lost = world
        .pieces_of(&chunk0)
        .into_iter()
        .find(|piece| piece.member_id == "m0")
        .expect("chunk 0 has a copy on m0");
    world.remove_member_object("m0", &lost.physical_key).await;
    assert_eq!(
        world.data_count("m0").await,
        1,
        "one replica of chunk 0 is gone from m0"
    );
    world.remount();
    let degraded = world.get_full(KEY).await.unwrap();
    assert_eq!(
        degraded, data,
        "the replica on m1 must serve the missing copy"
    );
    println!(
        "LIVE mirror-two: read succeeded after deleting chunk 0's copy on m0 (domains d0/d1 are \
         declared named labels on the same endpoint/bucket, not verified failure domains)"
    );
    world.cleanup().await;
}
