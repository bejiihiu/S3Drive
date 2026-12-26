//! Piece intent crash matrix (design §5.4 A): write/repair/move/delete intents
//! left pending while the member objects are absent, present and matching,
//! foreign, offline or under a moved etag.

use super::*;
use s3drive_capacity::{PoolLimits, member_total};
use s3drive_catalog::pool::journal::{NewPieceIntent, begin_piece_intent, piece_intent_at};
use s3drive_catalog::pool::ledger::{MemberLimit, NewReservation, member_capacities, reserve};
use s3drive_catalog::pool::model::{PieceOp, PieceState};
use s3drive_catalog::pool::{CatalogError, ChunkId as CatalogChunkId, piece_delete_confirmed};

#[derive(Debug)]
#[allow(dead_code)]
pub(super) struct TestErr(pub(super) String);

impl From<rusqlite::Error> for TestErr {
    fn from(error: rusqlite::Error) -> Self {
        TestErr(error.to_string())
    }
}

/// Write one open piece intent (and, when asked, the matching ledger claim on
/// the destination) the way a crashed writer leaves it.
fn add_intent(world: &ChunkWorld, intent: NewPieceIntent, reserve_dst: bool) -> u64 {
    let chunk_id = intent.chunk_id.clone();
    let piece_index = intent.piece_index;
    let bytes = intent.bytes;
    let dst_member = intent.dst_member.clone();
    let now = now_real_ms();
    world.write(|tx| -> Result<u64, TestErr> {
        let seq = begin_piece_intent(tx, intent, now).map_err(|e| TestErr(e.to_string()))?;
        if reserve_dst && let Some(member) = dst_member.as_deref() {
            let limits = PoolLimits::default();
            let limit = member_capacities(tx)
                .map_err(|e| TestErr(e.to_string()))?
                .iter()
                .find(|row| row.member_id == member)
                .and_then(|row| row.as_capacity())
                .map_or_else(MemberLimit::undeclared, |mut capacity| {
                    capacity.limit = Some(LIMIT);
                    match member_total(&capacity, &limits) {
                        Some(total) => MemberLimit::of(total),
                        None => MemberLimit::undeclared(),
                    }
                })
                .with_reserve(limits.reserve);
            let _ = reserve(
                tx,
                NewReservation {
                    member_id: member,
                    chunk_id: &chunk_id,
                    piece_index,
                    bytes,
                    owner: Some(seq),
                },
                limit,
                now,
            )
            .map_err(|e| TestErr(e.to_string()))?;
        }
        Ok(seq)
    })
}

fn intent_row(world: &ChunkWorld, seq: u64) -> s3drive_catalog::pool::PieceIntentRow {
    world.read(|conn| piece_intent_at(conn, seq)).unwrap()
}

fn other_member(world: &ChunkWorld, not: &str) -> String {
    ["a", "b", "c"]
        .into_iter()
        .find(|candidate| *candidate != not && world.probe(candidate).member().id() == *candidate)
        .unwrap()
        .to_owned()
}

pub(super) fn indexed_total(world: &ChunkWorld) -> u64 {
    world
        .capacity_rows()
        .iter()
        .map(|row| row.indexed_used)
        .sum()
}

/// A committed single-chunk raw file: the chunk hex, its one piece and bytes.
pub(super) struct RawPiece {
    pub(super) chunk_hex: String,
    pub(super) chunk_id: CatalogChunkId,
    pub(super) member: String,
    pub(super) physical: String,
    pub(super) etag: String,
    pub(super) checksum: s3drive_catalog::pool::model::Checksum,
    pub(super) data: Vec<u8>,
}

async fn committed_raw(world: &ChunkWorld, data: Vec<u8>) -> RawPiece {
    world.put_new(KEY, data.clone()).await;
    let chunk_hex = world.refs(KEY, 1)[0].chunk_id.as_str().to_owned();
    let piece = world.pieces_of(&chunk_hex)[0].clone();
    RawPiece {
        chunk_id: CatalogChunkId::parse(&chunk_hex).unwrap(),
        chunk_hex,
        member: piece.member_id.clone(),
        physical: piece.physical_key.clone(),
        etag: piece.member_etag.clone().unwrap(),
        checksum: piece.checksum.clone(),
        data,
    }
}

/// A chunk that is no longer referenced by any file: write generation 1 with
/// `old`, then overwrite with `new`. Returns the dead chunk's piece facts.
pub(super) async fn dead_raw_chunk(world: &ChunkWorld, old: Vec<u8>, new: Vec<u8>) -> RawPiece {
    let out = world.put_new(KEY, old.clone()).await;
    let rev = revision_etag(&out.revision);
    world
        .put_cond(KEY, new, WriteCondition::MatchEtag(rev))
        .await
        .unwrap();
    let chunk_hex = world.refs(KEY, 1)[0].chunk_id.as_str().to_owned();
    let piece = world.pieces_of(&chunk_hex)[0].clone();
    RawPiece {
        chunk_id: CatalogChunkId::parse(&chunk_hex).unwrap(),
        chunk_hex,
        member: piece.member_id.clone(),
        physical: piece.physical_key.clone(),
        etag: piece.member_etag.clone().unwrap(),
        checksum: piece.checksum.clone(),
        data: old,
    }
}

fn move_intent(piece: &RawPiece, dst_member: &str) -> NewPieceIntent {
    NewPieceIntent::new(
        PieceOp::MovePiece,
        piece.chunk_id.clone(),
        0,
        piece.data.len() as u64,
        piece.checksum.clone(),
    )
    .source(&piece.member)
    .source_physical(&piece.physical)
    .source_etag(&piece.etag)
    .destination(dst_member)
    .destination_physical(&piece.physical)
}

fn delete_intent(piece: &RawPiece, etag: &str) -> NewPieceIntent {
    NewPieceIntent::new(
        PieceOp::DeletePiece,
        piece.chunk_id.clone(),
        0,
        piece.data.len() as u64,
        piece.checksum.clone(),
    )
    .source(&piece.member)
    .source_physical(&piece.physical)
    .source_etag(etag)
}

#[tokio::test]
async fn piece_write_intent_for_an_offline_member_stays_pending_until_reachable() {
    let mut world = world("intent-offline");
    world.hub_arm(
        Some(WireMethod::Put),
        Some("chunks/r/"),
        0,
        Effect::HangBefore,
    );
    let data = content(40, 700);
    assert!(dies_mid_flight(world.put_cond(KEY, data.clone(), WriteCondition::CreateNew)).await);
    world.crash();
    world.mount();
    let dst_member = intent_row(&world, 1).dst_member.unwrap();
    world.probe(&dst_member).arm(
        Some(WireMethod::GetRange),
        None,
        0,
        Effect::Before(Wire::Unavailable),
    );

    let now = now_real_ms() + 120_000;
    let first = world.recover_stale(now, now - 60_000).await;
    assert_eq!(first.left_pending, 1, "{first:?}");
    assert_eq!(
        first.intents[0].outcome,
        s3drive_transaction::IntentRecoveryOutcome::LeftPending
    );
    assert_eq!(intent_row(&world, 1).state, PieceIntentState::Pending);
    // The transaction half still rolled back: the unreachable member only
    // holds the intent, not the whole file.
    assert_eq!(world.count_open_txns(), 0);

    world.probe(&dst_member).clear();
    let settled = world.recover_twice().await;
    assert_eq!(
        settled.intents[0].outcome,
        s3drive_transaction::IntentRecoveryOutcome::RolledBack
    );
    assert_eq!(intent_row(&world, 1).state, PieceIntentState::Abandoned);
    assert_eq!(world.count_reservations(), 0);
    // The rollback kept the unready chunk row while the intent was still pinning
    // it (gc_reachable follows open write intents); now GC owns it.
    assert_eq!(world.count_ready_zero_chunks(), 1);
    assert_eq!(world.count_piece_rows(), 0);
    assert!(world.file_row(KEY).is_none());
    let gc_now = now_real_ms();
    assert_eq!(world.gc_mark(gc_now).await.candidates, 1);
    assert_eq!(world.gc_sweep(gc_now, 0).await.swept_chunks, 1);
    assert_eq!(world.count_chunk_rows(), 0);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn a_future_stamped_piece_intent_is_settled_like_a_stale_one() {
    let mut world = world("intent-future");
    world.hub_arm(
        Some(WireMethod::Put),
        Some("chunks/r/"),
        0,
        Effect::HangBefore,
    );
    let data = content(41, 720);
    assert!(dies_mid_flight(world.put_cond(KEY, data.clone(), WriteCondition::CreateNew)).await);
    world.crash();
    world.mount();
    let now = now_real_ms();
    let future = i64::try_from(now + 3_600_000).unwrap();
    world.write(|tx| -> Result<(), CatalogError> {
        tx.execute(
            "UPDATE piece_journal SET touched_at_ms = ?1 WHERE seq = 1",
            rusqlite::params![future],
        )?;
        Ok(())
    });
    // The live window (now - 60s .. now) would hide a fresh row; a future stamp
    // is outside it on the other side and must be settled.
    let report = world.recover_stale(now, now - 60_000).await;
    assert_eq!(
        report.rolled_back, 2,
        "the intent and the txn settle: {report:?}"
    );
    assert_eq!(
        report.intents[0].outcome,
        s3drive_transaction::IntentRecoveryOutcome::RolledBack
    );
    assert_eq!(world.count_chunk_rows(), 0);
    assert_eq!(world.count_reservations(), 0);
    assert_eq!(world.count_open_intents(), 0);
    assert!(world.file_row(KEY).is_none());
    world.check_invariants().await;
}

#[tokio::test]
async fn move_piece_intent_with_matching_destination_finishes_the_swap() {
    let mut world = world("intent-move-swap");
    let piece = committed_raw(&world, content(42, 900)).await;
    let dst = other_member(&world, &piece.member);
    plant_object(&world, &dst, &piece.physical, &piece.data);
    let seq = add_intent(&world, move_intent(&piece, &dst), true);
    assert_eq!(world.count_reservations(), 1);
    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(
        report.intents[0].outcome,
        s3drive_transaction::IntentRecoveryOutcome::Settled,
        "{report:?}"
    );
    assert_eq!(intent_row(&world, seq).state, PieceIntentState::Committed);
    let rows = world.pieces_of(&piece.chunk_hex);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].member_id, dst);
    assert_eq!(rows[0].physical_key, piece.physical);
    assert_eq!(world.indexed_used(&piece.member), 0);
    assert_eq!(world.indexed_used(&dst), piece.data.len() as u64);
    assert_eq!(world.count_reservations(), 0);
    assert!(
        world
            .fake_member(&piece.member)
            .object(&piece.physical)
            .is_none()
    );
    assert_eq!(
        world.fake_member(&dst).object(&piece.physical).as_deref(),
        Some(piece.data.as_slice())
    );
    assert_eq!(world.get_full(KEY).await.unwrap(), piece.data);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn move_piece_intent_rolls_back_when_the_destination_is_absent() {
    let mut world = world("intent-move-rollback");
    let piece = committed_raw(&world, content(43, 880)).await;
    let dst = other_member(&world, &piece.member);
    let seq = add_intent(&world, move_intent(&piece, &dst), true);
    assert_eq!(world.count_reservations(), 1);
    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(
        report.intents[0].outcome,
        s3drive_transaction::IntentRecoveryOutcome::RolledBack
    );
    assert_eq!(intent_row(&world, seq).state, PieceIntentState::Abandoned);
    assert_eq!(world.count_reservations(), 0);
    assert_eq!(world.pieces_of(&piece.chunk_hex)[0].member_id, piece.member);
    assert_eq!(world.indexed_used(&piece.member), piece.data.len() as u64);
    assert_eq!(world.indexed_used(&dst), 0);
    assert!(
        world
            .fake_member(&piece.member)
            .object(&piece.physical)
            .is_some()
    );
    assert_eq!(world.get_full(KEY).await.unwrap(), piece.data);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn move_piece_intent_flags_a_foreign_destination_and_keeps_it() {
    let mut world = world("intent-move-foreign");
    let piece = committed_raw(&world, content(44, 860)).await;
    let dst = other_member(&world, &piece.member);
    let foreign = b"not the chunk we placed";
    plant_object(&world, &dst, &piece.physical, foreign);
    let seq = add_intent(&world, move_intent(&piece, &dst), true);
    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(
        report.intents[0].outcome,
        s3drive_transaction::IntentRecoveryOutcome::Flagged
    );
    assert_eq!(intent_row(&world, seq).state, PieceIntentState::Failed);
    assert_eq!(world.count_reservations(), 0);
    assert_eq!(world.pieces_of(&piece.chunk_hex)[0].member_id, piece.member);
    assert_eq!(
        world.fake_member(&dst).object(&piece.physical).as_deref(),
        Some(&foreign[..]),
        "the foreign object is never touched"
    );
    assert_eq!(world.indexed_used(&piece.member), piece.data.len() as u64);
    assert_eq!(world.indexed_used(&dst), 0);
    world.check_invariants().await;
}

#[tokio::test]
async fn move_piece_intent_never_deletes_a_source_whose_etag_moved() {
    let mut world = world("intent-move-etag");
    let piece = committed_raw(&world, content(45, 840)).await;
    let dst = other_member(&world, &piece.member);
    plant_object(&world, &dst, &piece.physical, &piece.data);
    // The source object was rewritten (new etag) after the intent was taken.
    world
        .fake_member(&piece.member)
        .put_external(&piece.physical, &piece.data);
    let seq = add_intent(&world, move_intent(&piece, &dst), true);
    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(
        report.intents[0].outcome,
        s3drive_transaction::IntentRecoveryOutcome::Flagged
    );
    assert_eq!(intent_row(&world, seq).state, PieceIntentState::Failed);
    assert_eq!(world.count_reservations(), 0);
    assert!(
        world
            .fake_member(&piece.member)
            .object(&piece.physical)
            .is_some(),
        "a moved etag must never be deleted"
    );
    assert!(world.fake_member(&dst).object(&piece.physical).is_some());
    assert_eq!(world.pieces_of(&piece.chunk_hex)[0].member_id, piece.member);
    assert_eq!(world.get_full(KEY).await.unwrap(), piece.data);
    world.check_invariants().await;
}

#[tokio::test]
async fn move_piece_intent_commits_the_destination_when_the_source_is_already_gone() {
    let mut world = world("intent-move-src-gone");
    let piece = committed_raw(&world, content(46, 820)).await;
    let dst = other_member(&world, &piece.member);
    plant_object(&world, &dst, &piece.physical, &piece.data);
    world.remove_object(&piece.member, &piece.physical).await;
    let seq = add_intent(&world, move_intent(&piece, &dst), true);
    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(
        report.intents[0].outcome,
        s3drive_transaction::IntentRecoveryOutcome::Settled,
        "{report:?}"
    );
    assert_eq!(intent_row(&world, seq).state, PieceIntentState::Committed);
    let rows = world.pieces_of(&piece.chunk_hex);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].member_id, dst);
    assert_eq!(world.indexed_used(&piece.member), 0);
    assert_eq!(world.indexed_used(&dst), piece.data.len() as u64);
    assert_eq!(world.count_reservations(), 0);
    assert_eq!(world.get_full(KEY).await.unwrap(), piece.data);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn move_piece_intent_for_an_offline_destination_stays_pending() {
    let mut world = world("intent-move-offline");
    let piece = committed_raw(&world, content(47, 800)).await;
    let dst = other_member(&world, &piece.member);
    plant_object(&world, &dst, &piece.physical, &piece.data);
    let seq = add_intent(&world, move_intent(&piece, &dst), true);
    world.crash();
    world.mount();
    world.probe(&dst).arm(
        Some(WireMethod::GetRange),
        Some("s3drive/chunks/"),
        0,
        Effect::Before(Wire::Unavailable),
    );
    let now = now_real_ms() + 120_000;
    let first = world.recover_stale(now, now - 60_000).await;
    assert_eq!(first.left_pending, 1, "{first:?}");
    assert_eq!(intent_row(&world, seq).state, PieceIntentState::Pending);
    assert_eq!(world.count_reservations(), 1);

    world.probe(&dst).clear();
    let settled = world.recover_twice().await;
    assert_eq!(
        settled.intents[0].outcome,
        s3drive_transaction::IntentRecoveryOutcome::Settled
    );
    assert_eq!(world.pieces_of(&piece.chunk_hex)[0].member_id, dst);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn delete_piece_intent_confirms_an_absent_source() {
    let mut world = world("intent-delete-absent");
    let dead = dead_raw_chunk(&world, content(48, 600), content(49, 700)).await;
    world.remove_object(&dead.member, &dead.physical).await;
    let seq = add_intent(&world, delete_intent(&dead, &dead.etag), false);
    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(
        report.intents[0].outcome,
        s3drive_transaction::IntentRecoveryOutcome::Settled,
        "{report:?}"
    );
    assert_eq!(intent_row(&world, seq).state, PieceIntentState::Committed);
    assert!(world.pieces_of(&dead.chunk_hex).is_empty());
    assert_eq!(indexed_total(&world), 700);
    assert_eq!(world.count_reservations(), 0);
    assert_eq!(world.get_full(KEY).await.unwrap(), content(49, 700));
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn delete_piece_intent_deletes_under_the_recorded_etag() {
    let mut world = world("intent-delete-etag");
    let dead = dead_raw_chunk(&world, content(50, 610), content(51, 710)).await;
    let seq = add_intent(&world, delete_intent(&dead, &dead.etag), false);
    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(
        report.intents[0].outcome,
        s3drive_transaction::IntentRecoveryOutcome::Settled
    );
    assert_eq!(intent_row(&world, seq).state, PieceIntentState::Committed);
    assert!(
        world
            .fake_member(&dead.member)
            .object(&dead.physical)
            .is_none()
    );
    assert!(world.pieces_of(&dead.chunk_hex).is_empty());
    assert_eq!(indexed_total(&world), 710);
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn delete_piece_intent_never_deletes_an_object_whose_etag_moved() {
    let mut world = world("intent-delete-moved");
    let dead = dead_raw_chunk(&world, content(52, 620), content(53, 720)).await;
    let foreign = b"somebody rewrote this piece";
    world
        .fake_member(&dead.member)
        .put_external(&dead.physical, foreign);
    let seq = add_intent(&world, delete_intent(&dead, &dead.etag), false);
    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(
        report.intents[0].outcome,
        s3drive_transaction::IntentRecoveryOutcome::Flagged
    );
    assert_eq!(intent_row(&world, seq).state, PieceIntentState::Failed);
    assert_eq!(
        world
            .fake_member(&dead.member)
            .object(&dead.physical)
            .as_deref(),
        Some(&foreign[..]),
        "the moved object must be left alone"
    );
    assert_eq!(world.pieces_of(&dead.chunk_hex).len(), 1);
    assert_eq!(indexed_total(&world), 620 + 720);
    world.check_local_invariants();
}

#[tokio::test]
async fn delete_piece_intent_flags_a_refused_conditional_delete_and_keeps_the_object() {
    let mut world = world("intent-delete-refused");
    let dead = dead_raw_chunk(&world, content(57, 640), content(58, 740)).await;
    let seq = add_intent(&world, delete_intent(&dead, &dead.etag), false);
    world.crash();
    world.mount();
    // The object still answers HEAD with the recorded etag but the conditional
    // DELETE answers 412 (it moved between the two calls).
    world
        .probe(&dead.member)
        .arm_delete_before(&dead.physical, Wire::PreconditionFailed);
    let report = world.recover_twice().await;
    assert_eq!(
        report.intents[0].outcome,
        s3drive_transaction::IntentRecoveryOutcome::Flagged
    );
    assert_eq!(intent_row(&world, seq).state, PieceIntentState::Failed);
    assert!(
        world
            .fake_member(&dead.member)
            .object(&dead.physical)
            .is_some(),
        "a refused conditional delete must keep the object"
    );
    assert_eq!(world.pieces_of(&dead.chunk_hex).len(), 1);
    assert_eq!(indexed_total(&world), 640 + 740);
    world.check_local_invariants();
}

#[tokio::test]
async fn delete_piece_intent_for_an_offline_member_stays_pending() {
    let mut world = world("intent-delete-offline");
    let dead = dead_raw_chunk(&world, content(54, 630), content(55, 730)).await;
    let seq = add_intent(&world, delete_intent(&dead, &dead.etag), false);
    world.crash();
    world.mount();
    world.probe(&dead.member).arm(
        Some(WireMethod::Head),
        Some(&dead.physical),
        0,
        Effect::Before(Wire::Unavailable),
    );
    let now = now_real_ms() + 120_000;
    let first = world.recover_stale(now, now - 60_000).await;
    assert_eq!(first.left_pending, 1, "{first:?}");
    assert_eq!(intent_row(&world, seq).state, PieceIntentState::Pending);
    assert!(
        world
            .fake_member(&dead.member)
            .object(&dead.physical)
            .is_some()
    );
    assert_eq!(world.pieces_of(&dead.chunk_hex).len(), 1);

    world.probe(&dead.member).clear();
    let settled = world.recover_twice().await;
    assert_eq!(
        settled.intents[0].outcome,
        s3drive_transaction::IntentRecoveryOutcome::Settled
    );
    assert!(
        world
            .fake_member(&dead.member)
            .object(&dead.physical)
            .is_none()
    );
    assert!(world.pieces_of(&dead.chunk_hex).is_empty());
    world.check_recovery_clean();
    world.check_invariants().await;
}

// --- repair_piece (EC shard reconstruction crash path) ---

struct EcChunkFacts {
    chunk_hex: String,
    shard_member: String,
    shard_key: String,
    shard_size: u64,
}

/// A committed EC 4+2 file with its shard 3 removed from the catalog and the
/// bucket: the state a repair intent starts from.
async fn ec_missing_shard(world: &ChunkWorld) -> EcChunkFacts {
    world.put_new(KEY, content(56, 1000)).await;
    let chunk_hex = world.refs(KEY, 1)[0].chunk_id.as_str().to_owned();
    let chunk = world.chunk(&chunk_hex).unwrap();
    assert_eq!(chunk.encoding, s3drive_catalog::pool::ChunkEncoding::Ec42);
    let shard_size = u64::from(s3drive_capacity::shard_size_for(chunk.size));
    let shard_row = world
        .pieces_of(&chunk_hex)
        .into_iter()
        .find(|piece| piece.piece_index == 3)
        .unwrap();
    let shard_key = ec_piece_key(&chunk_hex, 3);
    assert_eq!(shard_row.physical_key, shard_key);
    let shard_member = shard_row.member_id.clone();
    let cat_id = CatalogChunkId::parse(&chunk_hex).unwrap();
    world.write(|tx| -> Result<(), TestErr> {
        piece_delete_confirmed(tx, &cat_id, 3, &shard_member)
            .map_err(|e| TestErr(e.to_string()))?;
        Ok(())
    });
    world.remove_object(&shard_member, &shard_key).await;
    EcChunkFacts {
        chunk_hex,
        shard_member,
        shard_key,
        shard_size,
    }
}

fn repair_intent(facts: &EcChunkFacts, bytes: &[u8]) -> NewPieceIntent {
    let chunk_id = CatalogChunkId::parse(&facts.chunk_hex).unwrap();
    NewPieceIntent::new(
        PieceOp::RepairPiece,
        chunk_id,
        3,
        bytes.len() as u64,
        catalog_checksum(bytes),
    )
    .destination(&facts.shard_member)
    .destination_physical(&facts.shard_key)
}

#[tokio::test]
async fn repair_piece_intent_adopts_a_matching_reconstructed_shard() {
    let mut world = ec_world("intent-repair-adopt");
    let facts = ec_missing_shard(&world).await;
    let shard_bytes = content(77, facts.shard_size as usize);
    plant_object(&world, &facts.shard_member, &facts.shard_key, &shard_bytes);
    let seq = add_intent(&world, repair_intent(&facts, &shard_bytes), true);
    assert_eq!(world.count_reservations(), 1);
    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert!(
        matches!(
            report.intents[0].outcome,
            s3drive_transaction::IntentRecoveryOutcome::Adopted
                | s3drive_transaction::IntentRecoveryOutcome::Settled
        ),
        "{report:?}"
    );
    assert_eq!(intent_row(&world, seq).state, PieceIntentState::Committed);
    let rows = world.pieces_of(&facts.chunk_hex);
    assert_eq!(rows.len(), 6);
    let repaired = rows.iter().find(|piece| piece.piece_index == 3).unwrap();
    assert_eq!(repaired.member_id, facts.shard_member);
    assert_eq!(repaired.state, PieceState::Present);
    assert_eq!(world.indexed_used(&facts.shard_member), facts.shard_size);
    assert_eq!(world.count_reservations(), 0);
    assert_eq!(
        world
            .fake_member(&facts.shard_member)
            .object(&facts.shard_key)
            .as_deref(),
        Some(shard_bytes.as_slice())
    );
    world.check_recovery_clean();
    world.check_invariants().await;
}

#[tokio::test]
async fn repair_piece_intent_absent_rolls_back_and_releases_its_claim() {
    let mut world = ec_world("intent-repair-absent");
    let facts = ec_missing_shard(&world).await;
    let shard_bytes = content(77, facts.shard_size as usize);
    let seq = add_intent(&world, repair_intent(&facts, &shard_bytes), true);
    assert_eq!(world.count_reservations(), 1);
    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(
        report.intents[0].outcome,
        s3drive_transaction::IntentRecoveryOutcome::RolledBack
    );
    assert_eq!(intent_row(&world, seq).state, PieceIntentState::Abandoned);
    assert_eq!(world.count_reservations(), 0);
    assert_eq!(world.pieces_of(&facts.chunk_hex).len(), 5);
    assert_eq!(world.indexed_used(&facts.shard_member), 0);
    assert!(
        world
            .fake_member(&facts.shard_member)
            .object(&facts.shard_key)
            .is_none()
    );
    world.check_recovery_clean();
}

#[tokio::test]
async fn repair_piece_intent_flags_foreign_shard_bytes_and_keeps_them() {
    let mut world = ec_world("intent-repair-foreign");
    let facts = ec_missing_shard(&world).await;
    let expected = content(77, facts.shard_size as usize);
    let foreign = content(78, facts.shard_size as usize);
    plant_object(&world, &facts.shard_member, &facts.shard_key, &foreign);
    let seq = add_intent(&world, repair_intent(&facts, &expected), true);
    world.crash();
    world.mount();
    let report = world.recover_twice().await;
    assert_eq!(
        report.intents[0].outcome,
        s3drive_transaction::IntentRecoveryOutcome::Flagged
    );
    assert_eq!(intent_row(&world, seq).state, PieceIntentState::Failed);
    assert_eq!(world.count_reservations(), 0);
    assert_eq!(world.pieces_of(&facts.chunk_hex).len(), 5);
    assert_eq!(
        world
            .fake_member(&facts.shard_member)
            .object(&facts.shard_key)
            .as_deref(),
        Some(foreign.as_slice()),
        "a foreign shard object is never touched"
    );
    assert_eq!(world.count_reservations(), 0);
    assert_eq!(world.count_open_txns(), 0);
    // The flagged intent stays `failed` (not terminal) by design; only its
    // reservation is released.
    assert_eq!(
        world.count_open_intents(),
        1,
        "the flagged intent is still visible"
    );
}
