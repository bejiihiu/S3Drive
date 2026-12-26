//! Dedup and idempotency behaviour of the piece writer: reuse of a ready
//! chunk, dedup collision, a pending chunk id, an id pinned by an open intent,
//! cancellation and the catalog dedup probe wired to the planner.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::clone_on_copy)]

mod piece_write_support;

use s3drive_catalog::pool::{
    ChunkEncoding as CatEncoding, ChunkId as CatChunkId, NewChunk as CatNewChunk, PieceOp,
    PieceState as CatPieceState, chunk_insert,
};
use s3drive_chunk::{
    CatalogDedupProbe, ChunkDisposition, ChunkError, ChunkPolicy, ChunkWrite, ChunkWriteState,
    DedupProbe, ExistingChunk, NewChunk, PieceWriteError, Protection, WrittenChunk,
    compute_chunk_digests, plan_generation,
};
use s3drive_core::Checksum;
use s3drive_manifest::ChunkId;
use tokio_util::sync::CancellationToken;

use piece_write_support::{Fixture, NOW, manifest_id, raw_key};

fn fresh() -> CancellationToken {
    CancellationToken::new()
}

#[tokio::test]
async fn writing_the_same_chunk_again_is_reused_without_member_calls() {
    let fixture = Fixture::new("pw-reuse", &[("a", "da")]);
    let id = manifest_id(0x99, 10);
    let content = b"same bytes, same id";
    let first = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), content, Protection::Single),
            NOW,
            &fresh(),
        )
        .await
        .unwrap();
    assert_eq!(first.state, ChunkWriteState::Written);
    let requests = fixture.member_requests("a");
    let intents = fixture.intents(&id).len();

    let second = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), content, Protection::Single),
            NOW + 100,
            &fresh(),
        )
        .await
        .unwrap();
    assert_eq!(second.state, ChunkWriteState::Reused);
    assert!(second.is_reused());
    assert_eq!(second.bytes, 0);
    assert_eq!(second.physical_bytes(), content.len() as u64);
    assert_eq!(second.pieces.len(), 1);
    assert_eq!(second.pieces[0].member, first.pieces[0].member);
    assert_eq!(second.pieces[0].etag, first.pieces[0].etag);
    assert_eq!(second.pieces[0].state, CatPieceState::Present);
    assert_eq!(
        fixture.member_requests("a"),
        requests,
        "no member call on reuse"
    );
    assert_eq!(fixture.intents(&id).len(), intents);
    assert_eq!(fixture.indexed_used("a"), content.len() as u64);
}

#[tokio::test]
async fn a_chunk_id_holding_other_content_is_a_dedup_collision() {
    let fixture = Fixture::new("pw-collision", &[("a", "da")]);
    let id = manifest_id(0xAA, 11);
    let first = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), b"content one", Protection::Single),
            NOW,
            &fresh(),
        )
        .await
        .unwrap();
    let requests = fixture.member_requests("a");

    let error = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), b"content two", Protection::Single),
            NOW,
            &fresh(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.dedup_collision(), Some(&id), "{error}");
    assert_eq!(
        fixture.member_requests("a"),
        requests,
        "collision costs no member call"
    );
    // the original bytes and rows are untouched
    assert_eq!(
        fixture.member_object("a", &raw_key(&id)).as_deref(),
        Some(b"content one".as_slice())
    );
    assert_eq!(fixture.pieces(&id).len(), 1);
    assert_eq!(fixture.chunk_row(&id).unwrap().size, 11);
    assert!(first.pieces[0].etag.is_some());
}

#[tokio::test]
async fn an_unready_chunk_row_is_never_reused_or_overwritten() {
    let fixture = Fixture::new("pw-pending", &[("a", "da")]);
    let id = manifest_id(0xBB, 12);
    let content = b"pending content";
    let digests = compute_chunk_digests(content).unwrap();
    let cat_id = CatChunkId::parse(&id.to_hex()).unwrap();
    let checksum = s3drive_catalog::pool::Checksum::from_core(&digests.checksum_wire);
    fixture
        .shared
        .lock()
        .unwrap()
        .write_immediate(|tx| {
            chunk_insert(
                tx,
                CatNewChunk::new(
                    cat_id.clone(),
                    content.len() as u64,
                    checksum.clone(),
                    CatEncoding::Raw,
                    1,
                    digests
                        .block_digests
                        .iter()
                        .flat_map(|digest| digest.iter().copied())
                        .collect(),
                    NOW,
                ),
            )
        })
        .unwrap();

    let error = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), content, Protection::Single),
            NOW,
            &fresh(),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        PieceWriteError::ChunkPending { chunk_id } if chunk_id == id
    ));
    assert_eq!(fixture.member_requests("a"), 0);
    assert!(fixture.intents(&id).is_empty());
    assert_eq!(fixture.total_reservations(), 0);
    assert!(!fixture.chunk_row(&id).unwrap().ready);
}

#[tokio::test]
async fn an_open_intent_for_the_chunk_refuses_before_any_write() {
    let fixture = Fixture::new("pw-intent-open", &[("a", "da")]);
    let id = manifest_id(0xCC, 13);
    let content = b"pinned by an open intent";
    let cat_id = CatChunkId::parse(&id.to_hex()).unwrap();
    let checksum = s3drive_catalog::pool::Checksum::parse("sha256:AAAA").unwrap();
    let seq = fixture
        .shared
        .lock()
        .unwrap()
        .write_immediate(|tx| {
            let intent = s3drive_catalog::pool::journal::NewPieceIntent::new(
                PieceOp::WritePiece,
                cat_id.clone(),
                0,
                content.len() as u64,
                checksum.clone(),
            )
            .destination("a")
            .destination_physical(raw_key(&id));
            s3drive_catalog::pool::journal::begin_piece_intent(tx, intent, NOW)
        })
        .unwrap();

    let error = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), content, Protection::Single),
            NOW,
            &fresh(),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        PieceWriteError::IntentOpen { chunk_id, seq: got } if chunk_id == id && got == seq
    ));
    assert_eq!(fixture.total_reservations(), 0);
    assert_eq!(fixture.member_requests("a"), 0);
    assert!(fixture.chunk_row(&id).is_none());
}

#[tokio::test]
async fn a_pre_cancelled_token_writes_nothing() {
    let fixture = Fixture::new("pw-precancel", &[("a", "da")]);
    let id = manifest_id(0xDD, 14);
    let token = CancellationToken::new();
    token.cancel();
    let error = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), b"cancelled", Protection::Single),
            NOW,
            &token,
        )
        .await
        .unwrap_err();
    assert!(error.is_cancelled(), "{error}");
    assert!(fixture.chunk_row(&id).is_none());
    assert!(fixture.intents(&id).is_empty());
    assert_eq!(fixture.total_reservations(), 0);
    assert_eq!(fixture.member_requests("a"), 0);
}

#[tokio::test]
async fn the_catalog_dedup_probe_matches_the_planner_contract() {
    let fixture = Fixture::new("pw-probe", &[("a", "da")]);
    let probe = CatalogDedupProbe::new(std::sync::Arc::clone(&fixture.shared));
    let key = [0x5Au8; 32];
    let content = b"dedup me";
    let id = ChunkId::content_keyed(&key, content);

    // absent before the write
    assert_eq!(probe.lookup(&id), ExistingChunk::Absent);

    // plan with the probe: absent -> New under the keyed id
    let policy = ChunkPolicy {
        dedup: true,
        ..ChunkPolicy::default()
    };
    let plan = plan_generation(
        None,
        &[NewChunk::new(content)],
        &policy,
        Protection::Single,
        Some(&key),
        Some(&probe),
    )
    .unwrap();
    assert_eq!(plan.chunks[0].id, id);
    assert!(matches!(plan.chunks[0].disposition, ChunkDisposition::New));

    // write it, then the probe says Ready with the same digest and the planner reuses it
    fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), content, Protection::Single),
            NOW,
            &fresh(),
        )
        .await
        .unwrap();
    let digests = compute_chunk_digests(content).unwrap();
    assert_eq!(
        probe.lookup(&id),
        ExistingChunk::Ready {
            size: content.len() as u32,
            checksum: digests.checksum,
        }
    );
    let plan = plan_generation(
        None,
        &[NewChunk::new(content)],
        &policy,
        Protection::Single,
        Some(&key),
        Some(&probe),
    )
    .unwrap();
    assert_eq!(plan.chunks[0].id, id);
    assert!(matches!(
        plan.chunks[0].disposition,
        ChunkDisposition::ReusedExisting
    ));

    // a pending row for a keyed id is a dedup miss: the planner picks a random id
    let pending_id = ChunkId::content_keyed(&key, b"pending dedup");
    let pending_cat = CatChunkId::parse(&pending_id.to_hex()).unwrap();
    let pending_checksum = s3drive_catalog::pool::Checksum::parse("sha256:AAAA").unwrap();
    fixture
        .shared
        .lock()
        .unwrap()
        .write_immediate(|tx| {
            chunk_insert(
                tx,
                CatNewChunk::new(
                    pending_cat,
                    13,
                    pending_checksum,
                    CatEncoding::Raw,
                    1,
                    vec![0u8; 32],
                    NOW,
                ),
            )
        })
        .unwrap();
    assert_eq!(probe.lookup(&pending_id), ExistingChunk::Pending);
    let plan = plan_generation(
        None,
        &[NewChunk::new(b"pending dedup")],
        &policy,
        Protection::Single,
        Some(&key),
        Some(&probe),
    )
    .unwrap();
    assert_ne!(plan.chunks[0].id, pending_id);
    assert!(matches!(plan.chunks[0].disposition, ChunkDisposition::New));

    // a ready row whose digest differs is a collision for the planner
    let collided_id = ChunkId::content_keyed(&key, b"collided content");
    let collided_cat = CatChunkId::parse(&collided_id.to_hex()).unwrap();
    fixture
        .shared
        .lock()
        .unwrap()
        .write_immediate(|tx| {
            chunk_insert(
                tx,
                CatNewChunk::new(
                    collided_cat,
                    5,
                    s3drive_catalog::pool::Checksum::parse("sha256:BBBB").unwrap(),
                    CatEncoding::Raw,
                    1,
                    vec![0u8; 32],
                    NOW,
                )
                .with_ready(true),
            )
        })
        .unwrap();
    let error = plan_generation(
        None,
        &[NewChunk::new(b"collided content")],
        &policy,
        Protection::Single,
        Some(&key),
        Some(&probe),
    )
    .unwrap_err();
    assert!(matches!(error, ChunkError::DedupCollision(got) if got == collided_id));
}

#[tokio::test]
async fn plan_generation_defaults_are_unchanged_without_dedup() {
    // dedup off -> random id, writer stores it once
    let fixture = Fixture::new("pw-dedup-off", &[("a", "da")]);
    let policy = ChunkPolicy::default();
    let content = b"off means random ids";
    let plan = plan_generation(
        None,
        &[NewChunk::new(content)],
        &policy,
        Protection::Single,
        None,
        None,
    )
    .unwrap();
    let id = plan.chunks[0].id.clone();
    assert!(matches!(plan.chunks[0].disposition, ChunkDisposition::New));
    let written: WrittenChunk = fixture
        .writer
        .write_chunk(
            ChunkWrite::new(id.clone(), content, Protection::Single),
            NOW,
            &fresh(),
        )
        .await
        .unwrap();
    assert_eq!(written.chunk_id, id);
    assert_eq!(fixture.pieces(&id).len(), 1);
    // the row's checksum is the wire SHA-256 of the chunk content
    let checksum: Checksum = compute_chunk_digests(content).unwrap().checksum_wire;
    assert_eq!(fixture.pieces(&id)[0].checksum.to_core().unwrap(), checksum);
}

#[test]
fn failure_helpers_stay_typed() {
    // a small compile-time guard that the public error still exposes the
    // collision accessors callers match on
    let error: PieceWriteError = ChunkError::Cancelled.into();
    assert!(error.is_cancelled());
    assert!(error.piece_collision().is_none());
    assert!(error.dedup_collision().is_none());
}
