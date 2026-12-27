//! T19: the transaction FSM, planned-chunk states, wire-condition mapping,
//! base-generation conflicts, active-transaction uniqueness and the piece
//! intent protocol — through the public API, on a real in-memory catalog.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_catalog::pool::journal::NewPieceIntent;
use s3drive_catalog::pool::{PoolCatalog, PoolMeta};
use s3drive_core::{Etag, ReadCondition, Revision, WriteCondition};
use s3drive_manifest::{ChunkEncoding, ChunkId, Digest32, FileRef, ManifestChunk};
use s3drive_storage::StorageError;
use s3drive_transaction::intent::MAX_PIECE_INDEX;
use s3drive_transaction::state::{CurrentRevision, TxnChunk, TxnChunkState, TxnStart};
use s3drive_transaction::{
    IntentOutcome, PieceEndpoint, PieceIntent, PieceIntentState, PieceOp, TXN_FORMAT_VERSION,
    TxnError, TxnKind, TxnRecord, TxnState, TxnStateTransition, abort_txn, advance_txn, begin_txn,
    check_active_uniqueness, check_base_generation, check_condition, mark_txn_commit_in,
    new_txn_id, txn_get, txn_state,
};
use uuid::Uuid;

const NOW: u64 = 1_700_000_000_000;
const CHUNK: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

fn checksum(seed: u8) -> Digest32 {
    Digest32::sha256([seed; 32])
}

fn chunk_id() -> ChunkId {
    ChunkId::parse(CHUNK).unwrap()
}

fn physical(kind: char, id: &str) -> String {
    format!("s3drive/chunks/{kind}/{}/{id}", &id[..2])
}

fn catalog() -> PoolCatalog {
    PoolCatalog::open_in_memory(PoolMeta::new("fsm-pool"), NOW).unwrap()
}

// ---------------------------------------------------------------------------
// FSM
// ---------------------------------------------------------------------------

#[test]
fn the_transaction_fsm_has_exactly_the_designed_edges() {
    use TxnState::*;
    let states = [Prepare, Generate, Upload, Verify, Commit, Complete, Aborted];
    let expected = |from: TxnState, to: TxnState| match (from, to) {
        (Prepare, Generate)
        | (Generate, Upload)
        | (Upload, Verify)
        | (Verify, Commit)
        | (Commit, Complete) => true,
        (Complete, Complete) | (Aborted, Aborted) => true,
        (_, Aborted) => !from.is_terminal(),
        (a, b) => a == b,
    };
    for from in states {
        for to in states {
            assert_eq!(
                from.can_transition(to),
                expected(from, to),
                "{from:?} -> {to:?}"
            );
            match from.advance(to) {
                Ok(reached) => {
                    assert_eq!(reached, to);
                    assert!(expected(from, to));
                }
                Err(TxnError::IllegalTransition { from: f, to: t }) => {
                    assert_eq!((f, t), (from, to));
                    assert!(!expected(from, to));
                }
                Err(other) => panic!("unexpected error {other:?}"),
            }
        }
    }
    // a handful of the refusals spelled out, so the table cannot drift silently
    for (from, to) in [
        (Prepare, Upload),
        (Prepare, Complete),
        (Generate, Verify),
        (Upload, Commit),
        (Verify, Complete),
        (Verify, Generate),
        (Commit, Verify),
        (Complete, Aborted),
        (Complete, Prepare),
        (Aborted, Prepare),
        (Aborted, Complete),
    ] {
        let error = from.advance(to).unwrap_err();
        assert!(
            matches!(error, TxnError::IllegalTransition { .. }),
            "{from:?} -> {to:?}: {error:?}"
        );
    }
    assert_eq!(Prepare.successor(), Some(Generate));
    assert_eq!(Generate.successor(), Some(Upload));
    assert_eq!(Upload.successor(), Some(Verify));
    assert_eq!(Verify.successor(), Some(Commit));
    assert_eq!(Commit.successor(), Some(Complete));
    assert_eq!(Complete.successor(), None);
    assert_eq!(Aborted.successor(), None);
    for state in states {
        assert_eq!(
            state.as_str(),
            match state {
                Prepare => "prepare",
                Generate => "generate",
                Upload => "upload",
                Verify => "verify",
                Commit => "commit",
                Complete => "complete",
                Aborted => "aborted",
            }
        );
    }
}

#[test]
fn a_record_advance_is_idempotent_and_updates_the_stamp() {
    let key = "s3drive/data/a.bin";
    let mut record = TxnRecord {
        format: TXN_FORMAT_VERSION,
        id: new_txn_id(),
        kind: TxnKind::Put,
        file_ref: FileRef::of_key(key),
        file_key: key.to_owned(),
        base_generation: 0,
        new_generation: 1,
        state: TxnState::Prepare,
        manifest_sha256: None,
        size: 0,
        updated_at_ms: 10,
    };
    record.advance_state(TxnState::Prepare, 99).unwrap();
    assert_eq!(record.state, TxnState::Prepare);
    assert_eq!(
        record.updated_at_ms, 10,
        "a no-op advance leaves the record byte-identical"
    );
    record.advance_state(TxnState::Generate, 20).unwrap();
    assert_eq!(record.state, TxnState::Generate);
    assert_eq!(record.updated_at_ms, 20);
    assert!(matches!(
        record.advance_state(TxnState::Complete, 30),
        Err(TxnError::IllegalTransition {
            from: TxnState::Generate,
            to: TxnState::Complete
        })
    ));
    assert_eq!(record.state, TxnState::Generate);
    assert_eq!(record.updated_at_ms, 20);
}

#[test]
fn txn_ids_are_uuid_v7_and_unique() {
    let one = new_txn_id();
    let two = new_txn_id();
    assert_ne!(one, two);
    let parsed: Uuid = one.parse().unwrap();
    assert_eq!(parsed.get_version_num(), 7);
    let start = TxnStart::new(TxnKind::Put, "s3drive/data/a.bin", 0, 4 << 20, 0, NOW);
    assert_eq!(start.new_generation, 1);
    assert_eq!(start.file_ref, FileRef::of_key("s3drive/data/a.bin"));
    assert_eq!(start.upload_id, None);
}

// ---------------------------------------------------------------------------
// planned chunks
// ---------------------------------------------------------------------------

fn manifest_chunk(index: u64, encoding: ChunkEncoding) -> ManifestChunk {
    ManifestChunk {
        index,
        id: chunk_id(),
        size: 1024,
        checksum: checksum(1),
        encoding,
        blocks_digest: checksum(2),
    }
}

#[test]
fn chunk_states_and_validation() {
    use TxnChunkState::*;
    assert!(Planned.can_transition(Uploaded));
    assert!(Planned.can_transition(Reused));
    assert!(Uploaded.can_transition(Verified));
    assert!(Planned.can_transition(Planned));
    assert!(!Uploaded.can_transition(Reused));
    assert!(!Verified.can_transition(Uploaded));
    assert!(!Reused.can_transition(Planned));
    assert!(!Planned.can_transition(Verified));
    assert!(Verified.is_terminal() && Reused.is_terminal());
    assert!(!Planned.is_terminal() && !Uploaded.is_terminal());
    assert_eq!(Planned.as_str(), "planned");
    assert_eq!(Uploaded.as_str(), "uploaded");
    assert_eq!(Verified.as_str(), "verified");
    assert_eq!(Reused.as_str(), "reused");
    assert!(matches!(
        Verified.advance(Uploaded, 3),
        Err(TxnError::IllegalChunkTransition { chunk_index: 3, .. })
    ));

    let entry = manifest_chunk(1, ChunkEncoding::Raw);
    let mut chunk = TxnChunk::planned(&entry, 1);
    chunk.validate().unwrap();
    assert_eq!(chunk.chunk_index, 1);
    assert_eq!(chunk.chunk_id, chunk_id());
    assert_eq!(chunk.size, 1024);
    assert_eq!(chunk.state, Planned);
    chunk.advance_state(Uploaded).unwrap();
    assert_eq!(chunk.state, Uploaded);
    chunk.advance_state(Verified).unwrap();
    assert!(chunk.advance_state(Uploaded).is_err());

    let reused = TxnChunk::reused(&entry, 2);
    assert_eq!(reused.state, Reused);
    reused.validate().unwrap();

    let ec = TxnChunk::planned(&manifest_chunk(0, ChunkEncoding::Ec42), 2);
    assert!(matches!(ec.validate(), Err(TxnError::InvalidChunk { .. })));

    let mut wrong_alg = TxnChunk::planned(&entry, 1);
    wrong_alg.checksum.alg = 7;
    assert!(matches!(
        wrong_alg.validate(),
        Err(TxnError::InvalidChunk { .. })
    ));

    let mut zero = TxnChunk::planned(&entry, 1);
    zero.size = 0;
    assert!(matches!(
        zero.validate(),
        Err(TxnError::InvalidChunk { .. })
    ));

    let mut too_big = TxnChunk::planned(&entry, 1);
    too_big.size = (64 << 20) + 1;
    assert!(matches!(
        too_big.validate(),
        Err(TxnError::InvalidChunk { .. })
    ));

    let mut copies = TxnChunk::planned(&entry, 3);
    assert!(matches!(
        copies.validate(),
        Err(TxnError::InvalidChunk { .. })
    ));
    copies.copies = 0;
    assert!(matches!(
        copies.validate(),
        Err(TxnError::InvalidChunk { .. })
    ));
}

// ---------------------------------------------------------------------------
// transaction start + catalog rows
// ---------------------------------------------------------------------------

#[test]
fn txn_start_validation_refuses_bad_shapes() {
    let ok = TxnStart::new(TxnKind::Put, "s3drive/data/a.bin", 0, 4 << 20, 10, NOW);
    ok.validate().unwrap();

    let mut bad = ok.clone();
    bad.file_ref = FileRef::of_key("s3drive/data/b.bin");
    assert!(matches!(
        bad.validate(),
        Err(TxnError::InvalidRequest { .. })
    ));

    let mut bad = ok.clone();
    bad.new_generation = 3;
    assert!(matches!(
        bad.validate(),
        Err(TxnError::InvalidRequest { .. })
    ));

    let mut bad = ok.clone();
    bad.chunk_size = 3 << 20;
    assert!(matches!(
        bad.validate(),
        Err(TxnError::InvalidRequest { .. })
    ));

    let mut bad = ok.clone();
    bad.file_key = ".s3drive/heads/x".to_owned();
    bad.file_ref = FileRef::of_key(".s3drive/heads/x");
    assert!(matches!(bad.validate(), Err(TxnError::Catalog(_))));

    let mut bad = ok.clone();
    bad.id = "../escape".to_owned();
    assert!(matches!(bad.validate(), Err(TxnError::Control(_))));

    let multipart = TxnStart::new(TxnKind::Multipart, "s3drive/data/a.bin", 0, 4 << 20, 0, NOW);
    assert!(matches!(
        multipart.validate(),
        Err(TxnError::InvalidRequest { .. })
    ));
    multipart.clone().multipart("chk1:abc").validate().unwrap();

    let put_with_upload = ok.clone().multipart("chk1:abc");
    assert!(matches!(
        put_with_upload.validate(),
        Err(TxnError::InvalidRequest { .. })
    ));
}

#[test]
fn one_active_transaction_per_file_and_generation_slot() {
    let mut catalog = catalog();
    let first =
        TxnStart::new(TxnKind::Put, "s3drive/data/a.bin", 0, 4 << 20, 0, NOW).with_id("txn-1");
    let second =
        TxnStart::new(TxnKind::Put, "s3drive/data/a.bin", 0, 4 << 20, 0, NOW).with_id("txn-2");
    let other_file =
        TxnStart::new(TxnKind::Put, "s3drive/data/b.bin", 0, 4 << 20, 0, NOW).with_id("txn-3");

    catalog.write_immediate(|tx| begin_txn(tx, &first)).unwrap();
    let duplicate_id = catalog
        .write_immediate(|tx| begin_txn(tx, &first))
        .unwrap_err();
    assert!(
        matches!(duplicate_id, TxnError::TxnExists { .. }),
        "{duplicate_id:?}"
    );

    let blocked = catalog
        .write_immediate(|tx| begin_txn(tx, &second))
        .unwrap_err();
    match blocked {
        TxnError::ActiveTxnExists {
            file_key,
            new_generation,
            existing,
        } => {
            assert_eq!(file_key, "s3drive/data/a.bin");
            assert_eq!(new_generation, 1);
            assert_eq!(existing, "txn-1");
        }
        other => panic!("unexpected {other:?}"),
    }

    // another file's slot is free
    catalog
        .write_immediate(|tx| begin_txn(tx, &other_file))
        .unwrap();

    let state = catalog.read_with(|conn| txn_state(conn, "txn-1")).unwrap();
    assert_eq!(state, Some(TxnState::Prepare));
    let row = catalog
        .read_with(|conn| txn_get(conn, "txn-1"))
        .unwrap()
        .unwrap();
    assert_eq!(row.kind, s3drive_catalog::pool::TxnKind::Put);
    assert_eq!(row.file_key, "s3drive/data/a.bin");
    assert_eq!(row.base_generation, 0);
    assert_eq!(row.new_generation, 1);
    assert_eq!(row.state, s3drive_catalog::pool::TxnState::Prepare);
    assert_eq!(row.created_at_ms, NOW);

    // the check refuses inside a read too
    let read_refusal = catalog
        .read_with(|conn| check_active_uniqueness(conn, "s3drive/data/a.bin", 1, None))
        .unwrap_err();
    assert!(matches!(read_refusal, TxnError::ActiveTxnExists { .. }));

    // abort frees the slot; a terminal row no longer blocks
    assert!(abort_txn(&mut catalog, "txn-1", NOW + 1).unwrap());
    assert!(
        !abort_txn(&mut catalog, "txn-1", NOW + 2).unwrap(),
        "abort is idempotent on a terminal row"
    );
    catalog
        .write_immediate(|tx| begin_txn(tx, &second))
        .unwrap();
}

#[test]
fn stored_state_advance_walks_only_legal_edges() {
    let mut catalog = catalog();
    let start =
        TxnStart::new(TxnKind::Put, "s3drive/data/a.bin", 0, 4 << 20, 0, NOW).with_id("txn-1");
    catalog.write_immediate(|tx| begin_txn(tx, &start)).unwrap();

    let jumped = catalog
        .write_immediate(|tx| advance_txn(tx, "txn-1", TxnState::Upload, NOW + 1))
        .unwrap_err();
    assert!(matches!(
        jumped,
        TxnError::IllegalTransition {
            from: TxnState::Prepare,
            to: TxnState::Upload
        }
    ));
    assert_eq!(
        catalog.read_with(|conn| txn_state(conn, "txn-1")).unwrap(),
        Some(TxnState::Prepare),
        "refusal writes nothing"
    );

    for next in [TxnState::Generate, TxnState::Upload, TxnState::Verify] {
        catalog
            .write_immediate(|tx| advance_txn(tx, "txn-1", next, NOW + 2))
            .unwrap();
    }
    assert_eq!(
        catalog.read_with(|conn| txn_state(conn, "txn-1")).unwrap(),
        Some(TxnState::Verify)
    );

    let unknown = catalog
        .write_immediate(|tx| advance_txn(tx, "nope", TxnState::Aborted, NOW))
        .unwrap_err();
    assert!(matches!(unknown, TxnError::UnknownTxn { .. }));

    // verify -> commit needs the manifest digest
    let committed = mark_txn_commit_in(
        &mut catalog,
        "txn-1",
        &format!(".s3drive/chunks/manifests/x/{:020}.cbor", 1),
        &"ab".repeat(32),
        0,
        NOW + 3,
    );
    committed.unwrap();
    let row = catalog
        .read_with(|conn| txn_get(conn, "txn-1"))
        .unwrap()
        .unwrap();
    assert_eq!(row.state, s3drive_catalog::pool::TxnState::Commit);
    assert_eq!(row.manifest_sha256, Some("ab".repeat(32)));

    // commit -> complete happens with the generation commit; check abort path
    // from commit is legal and frees the slot
    assert!(abort_txn(&mut catalog, "txn-1", NOW + 4).unwrap());
    let aborted = mark_txn_commit_in(
        &mut catalog,
        "txn-1",
        &format!(".s3drive/chunks/manifests/x/{:020}.cbor", 1),
        &"ab".repeat(32),
        0,
        NOW + 5,
    )
    .unwrap_err();
    assert!(matches!(aborted, TxnError::Aborted { .. }));
}

#[test]
fn a_commit_stage_without_verify_is_an_illegal_transition() {
    let mut catalog = catalog();
    let start =
        TxnStart::new(TxnKind::Put, "s3drive/data/a.bin", 0, 4 << 20, 0, NOW).with_id("txn-early");
    catalog.write_immediate(|tx| begin_txn(tx, &start)).unwrap();
    let refused = mark_txn_commit_in(
        &mut catalog,
        "txn-early",
        ".s3drive/chunks/manifests/x/00000000000000000001.cbor",
        &"ab".repeat(32),
        0,
        NOW + 1,
    )
    .unwrap_err();
    assert!(matches!(
        refused,
        TxnError::IllegalTransition {
            from: TxnState::Prepare,
            to: TxnState::Commit
        }
    ));
    // a different manifest digest on an already-committed row is refused
    let start =
        TxnStart::new(TxnKind::Put, "s3drive/data/b.bin", 0, 4 << 20, 0, NOW).with_id("txn-late");
    catalog.write_immediate(|tx| begin_txn(tx, &start)).unwrap();
    for next in [TxnState::Generate, TxnState::Upload, TxnState::Verify] {
        catalog
            .write_immediate(|tx| advance_txn(tx, "txn-late", next, NOW + 1))
            .unwrap();
    }
    mark_txn_commit_in(
        &mut catalog,
        "txn-late",
        ".s3drive/chunks/manifests/x/00000000000000000001.cbor",
        &"ab".repeat(32),
        0,
        NOW + 2,
    )
    .unwrap();
    let diff = mark_txn_commit_in(
        &mut catalog,
        "txn-late",
        ".s3drive/chunks/manifests/x/00000000000000000001.cbor",
        &"cd".repeat(32),
        0,
        NOW + 3,
    )
    .unwrap_err();
    assert!(matches!(diff, TxnError::PreconditionFailed { .. }));
}

// ---------------------------------------------------------------------------
// conditions and base generation
// ---------------------------------------------------------------------------

#[test]
fn write_condition_maps_to_storage_precondition_failed() {
    let etag = Etag::new("c1-abc").unwrap();
    let live = CurrentRevision {
        generation: 1,
        revision: "c1-abc",
        live: true,
    };
    let deleted = CurrentRevision {
        generation: 2,
        revision: "c2-abc",
        live: false,
    };
    assert!(check_condition(&WriteCondition::CreateNew, None).is_ok());
    assert!(check_condition(&WriteCondition::CreateNew, Some(&deleted)).is_ok());
    assert!(matches!(
        check_condition(&WriteCondition::CreateNew, Some(&live)),
        Err(StorageError::PreconditionFailed)
    ));
    assert!(check_condition(&WriteCondition::MatchEtag(etag.clone()), Some(&live)).is_ok());
    assert!(matches!(
        check_condition(&WriteCondition::MatchEtag(etag.clone()), None),
        Err(StorageError::PreconditionFailed)
    ));
    assert!(matches!(
        check_condition(&WriteCondition::MatchEtag(etag.clone()), Some(&deleted)),
        Err(StorageError::PreconditionFailed)
    ));
    assert!(matches!(
        check_condition(
            &WriteCondition::MatchEtag(Etag::new("c9-x").unwrap()),
            Some(&live)
        ),
        Err(StorageError::PreconditionFailed)
    ));
    assert!(
        check_condition(
            &WriteCondition::MatchRevision(Revision::from_etag(etag)),
            Some(&live)
        )
        .is_ok()
    );
    assert!(matches!(
        check_condition(
            &WriteCondition::MatchRevision(Default::default()),
            Some(&live)
        ),
        Err(StorageError::PreconditionFailed)
    ));
    assert!(matches!(
        check_condition(&WriteCondition::Unconditional, None),
        Err(StorageError::PreconditionFailed)
    ));
    assert!(matches!(
        check_condition(&WriteCondition::Unconditional, Some(&live)),
        Err(StorageError::PreconditionFailed)
    ));
}

#[test]
fn base_generation_mismatch_is_a_conflict() {
    assert!(check_base_generation("s3drive/data/a.bin", 2, 2).is_ok());
    match check_base_generation("s3drive/data/a.bin", 2, 3).unwrap_err() {
        TxnError::Conflict {
            file_key,
            base,
            current,
        } => {
            assert_eq!(file_key, "s3drive/data/a.bin");
            assert_eq!((base, current), (2, 3));
        }
        other => panic!("unexpected {other:?}"),
    }
    assert!(
        check_base_generation("s3drive/data/a.bin", 0, 1)
            .unwrap_err()
            .is_conflict()
    );
}

// ---------------------------------------------------------------------------
// piece intent protocol
// ---------------------------------------------------------------------------

fn dst() -> PieceEndpoint {
    PieceEndpoint::destination("gcs", physical('r', CHUNK))
}

fn src() -> PieceEndpoint {
    PieceEndpoint::source("aws", physical('r', CHUNK), "\"etag-1\"")
}

#[test]
fn the_four_piece_ops_validate_with_the_fields_they_need() {
    assert_eq!(MAX_PIECE_INDEX, 5);
    let cid = chunk_id();
    let sum = checksum(3);

    let write = PieceIntent::write(cid.clone(), 0, 100, sum, "gcs", physical('r', CHUNK));
    write.validate().unwrap();

    let repair = PieceIntent::repair(cid.clone(), 2, 100, sum, "gcs", physical('e', CHUNK));
    repair.validate().unwrap();
    let repair_with_src = repair
        .clone()
        .with_source(PieceEndpoint::destination("aws", physical('e', CHUNK)));
    repair_with_src.validate().unwrap();

    let moved =
        PieceIntent::move_piece(cid.clone(), 0, 100, sum, src(), "gcs", physical('r', CHUNK));
    moved.validate().unwrap();

    let deleted = PieceIntent::delete(cid, 1, 100, sum, src());
    deleted.validate().unwrap();

    // write_piece: no source, destination required
    let mut bad = write.clone();
    bad.src = Some(src());
    assert!(matches!(
        bad.validate(),
        Err(TxnError::InvalidIntent {
            op: PieceOp::WritePiece,
            ..
        })
    ));
    let mut bad = write.clone();
    bad.dst = None;
    assert!(matches!(
        bad.validate(),
        Err(TxnError::InvalidIntent { .. })
    ));

    // repair: destination required
    let mut bad = repair.clone();
    bad.dst = None;
    assert!(matches!(
        bad.validate(),
        Err(TxnError::InvalidIntent {
            op: PieceOp::RepairPiece,
            ..
        })
    ));

    // move: source with etag, destination on another member
    let mut bad = moved.clone();
    bad.src.as_mut().unwrap().etag = None;
    assert!(matches!(
        bad.validate(),
        Err(TxnError::InvalidIntent {
            op: PieceOp::MovePiece,
            ..
        })
    ));
    let mut bad = moved.clone();
    bad.dst.as_mut().unwrap().member = "aws".to_owned();
    assert!(matches!(
        bad.validate(),
        Err(TxnError::InvalidIntent { .. })
    ));
    let mut bad = moved.clone();
    bad.dst.as_mut().unwrap().etag = Some("\"e\"".to_owned());
    assert!(matches!(
        bad.validate(),
        Err(TxnError::InvalidIntent { .. })
    ));
    let mut bad = moved.clone();
    bad.src = None;
    assert!(matches!(
        bad.validate(),
        Err(TxnError::InvalidIntent { .. })
    ));

    // delete: source with etag, no destination
    let mut bad = deleted.clone();
    bad.src.as_mut().unwrap().etag = None;
    assert!(matches!(
        bad.validate(),
        Err(TxnError::InvalidIntent {
            op: PieceOp::DeletePiece,
            ..
        })
    ));
    let mut bad = deleted.clone();
    bad.dst = Some(dst());
    assert!(matches!(
        bad.validate(),
        Err(TxnError::InvalidIntent { .. })
    ));

    // shared shape checks
    let mut bad = write.clone();
    bad.piece_index = 6;
    assert!(matches!(
        bad.validate(),
        Err(TxnError::InvalidIntent { .. })
    ));
    let mut bad = write.clone();
    bad.bytes = 0;
    assert!(matches!(
        bad.validate(),
        Err(TxnError::InvalidIntent { .. })
    ));
    let mut bad = write.clone();
    bad.checksum.alg = 2;
    assert!(matches!(
        bad.validate(),
        Err(TxnError::InvalidIntent { .. })
    ));
    let mut bad = write.clone();
    bad.dst.as_mut().unwrap().member = "Bad Member".to_owned();
    assert!(matches!(
        bad.validate(),
        Err(TxnError::InvalidIntent { .. })
    ));
    let mut bad = write.clone();
    bad.dst = Some(PieceEndpoint::destination("gcs", ".s3drive/chunks/r/aa/x"));
    assert!(matches!(
        bad.validate(),
        Err(TxnError::InvalidIntent { .. })
    ));
    let mut bad = write.clone();
    bad.dst = Some(PieceEndpoint::destination("gcs", "s3drive/data/a.bin"));
    assert!(matches!(
        bad.validate(),
        Err(TxnError::InvalidIntent { .. })
    ));
}

#[test]
fn piece_intent_conditions_and_catalog_conversion() {
    let cid = chunk_id();
    let sum = checksum(4);
    let write = PieceIntent::write(cid.clone(), 0, 100, sum, "gcs", physical('r', CHUNK));
    assert_eq!(write.write_condition(), Some(WriteCondition::CreateNew));
    assert!(write.delete_condition().unwrap().is_none());
    assert!(!write.touches_source());
    assert!(write.writes_destination());

    let repair = PieceIntent::repair(cid.clone(), 3, 100, sum, "gcs", physical('e', CHUNK));
    assert_eq!(repair.write_condition(), Some(WriteCondition::CreateNew));
    assert!(repair.delete_condition().unwrap().is_none());

    let moved =
        PieceIntent::move_piece(cid.clone(), 0, 100, sum, src(), "gcs", physical('r', CHUNK));
    assert!(moved.write_condition().is_none());
    assert!(moved.touches_source() && moved.writes_destination());
    let condition = moved.delete_condition().unwrap().unwrap();
    assert_eq!(
        condition,
        ReadCondition::new(Some(Etag::new("\"etag-1\"").unwrap()), None)
    );

    let deleted = PieceIntent::delete(cid, 0, 100, sum, src());
    assert!(deleted.write_condition().is_none());
    assert!(deleted.touches_source() && !deleted.writes_destination());
    assert!(deleted.delete_condition().unwrap().is_some());

    // a hand-built etag-less delete still refuses to produce a condition
    let mut bad = deleted.clone();
    bad.src.as_mut().unwrap().etag = None;
    assert!(matches!(
        bad.delete_condition(),
        Err(TxnError::InvalidIntent { .. })
    ));

    // conversion to the catalog intent keeps every field and passes its own check
    let intent = moved.to_new_piece_intent().unwrap();
    assert_eq!(intent.op, PieceOp::MovePiece);
    assert_eq!(intent.chunk_id.as_str(), CHUNK);
    assert_eq!(intent.piece_index, 0);
    assert_eq!(intent.bytes, 100);
    assert_eq!(intent.src_member.as_deref(), Some("aws"));
    assert_eq!(
        intent.src_physical.as_deref(),
        Some(physical('r', CHUNK).as_str())
    );
    assert_eq!(intent.src_etag.as_deref(), Some("\"etag-1\""));
    assert_eq!(intent.dst_member.as_deref(), Some("gcs"));
    assert_eq!(
        intent.dst_physical.as_deref(),
        Some(physical('r', CHUNK).as_str())
    );
    let write_intent: NewPieceIntent = write.to_new_piece_intent().unwrap();
    assert_eq!(write_intent.op, PieceOp::WritePiece);
    assert!(write_intent.validate().is_ok());

    // invalid intent refuses before any conversion
    let mut bad = write.clone();
    bad.bytes = 0;
    assert!(bad.to_new_piece_intent().is_err());

    // outcomes: the four a caller may finish with and their state mapping
    assert_eq!(IntentOutcome::Applied.state(), PieceIntentState::Applied);
    assert_eq!(
        IntentOutcome::Committed.state(),
        PieceIntentState::Committed
    );
    assert_eq!(IntentOutcome::Failed.state(), PieceIntentState::Failed);
    assert_eq!(
        IntentOutcome::Abandoned.state(),
        PieceIntentState::Abandoned
    );
    assert!(IntentOutcome::Committed.state().is_terminal());
    assert!(IntentOutcome::Abandoned.state().is_terminal());
    assert!(!IntentOutcome::Failed.state().is_terminal());
}
