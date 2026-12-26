//! The `chunk_transactions` / `chunk_txn_chunks` statements in the catalog:
//! opening at PREPARE, the FSM moves, the active-slot guard and the atomic
//! generation + complete commit.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use rusqlite::params;
use s3drive_catalog::pool::txns::{self, NewTxnStart, TxnComplete, TxnTableError};
use s3drive_catalog::pool::{FileRef, GenerationCommit, PoolCatalog, PoolMeta, TxnKind, TxnState};

const SHA: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const NOW: u64 = 1_000;

fn catalog() -> PoolCatalog {
    PoolCatalog::open_in_memory(PoolMeta::new("test-pool"), NOW).unwrap()
}

fn begin(
    catalog: &mut PoolCatalog,
    id: &str,
    file_key: &str,
    base: u64,
) -> Result<(), TxnTableError> {
    let file_ref = FileRef::of_key(file_key);
    catalog.write_immediate(|tx| {
        txns::begin_txn(
            tx,
            &NewTxnStart {
                id,
                kind: TxnKind::Put,
                file_key,
                file_ref: &file_ref,
                upload_id: None,
                base_generation: base,
                new_generation: base + 1,
                chunk_size: 16,
                size: 0,
                created_at_ms: NOW,
            },
        )
    })
}

#[test]
fn begin_advance_abort_and_the_active_slot_guard() {
    let mut catalog = catalog();
    begin(&mut catalog, "txn-1", "s3drive/data/a", 0).unwrap();
    let row = catalog
        .read_with(|conn| txns::txn_get(conn, "txn-1"))
        .unwrap()
        .unwrap();
    assert_eq!(row.state, TxnState::Prepare);
    assert_eq!(row.kind, TxnKind::Put);
    assert_eq!(row.base_generation, 0);
    assert_eq!(row.new_generation, 1);

    // duplicate id is refused
    let dup = begin(&mut catalog, "txn-1", "s3drive/data/b", 0).unwrap_err();
    assert!(matches!(dup, TxnTableError::TxnExists { id } if id == "txn-1"));

    // same file and generation while the first is open is refused
    let busy = begin(&mut catalog, "txn-2", "s3drive/data/a", 0).unwrap_err();
    match busy {
        TxnTableError::ActiveTxnExists {
            file_key,
            new_generation,
            existing,
        } => {
            assert_eq!(file_key, "s3drive/data/a");
            assert_eq!(new_generation, 1);
            assert_eq!(existing, "txn-1");
        }
        other => panic!("expected ActiveTxnExists, got {other}"),
    }

    // FSM: prepare -> generate -> upload; illegal jumps refused
    catalog
        .write_immediate(|tx| txns::advance_txn(tx, "txn-1", TxnState::Generate, NOW + 1))
        .unwrap();
    let illegal = catalog
        .write_immediate(|tx| txns::advance_txn(tx, "txn-1", TxnState::Commit, NOW + 2))
        .unwrap_err();
    assert!(matches!(
        illegal,
        TxnTableError::IllegalTransition {
            from: TxnState::Generate,
            to: TxnState::Commit
        }
    ));
    let moved = catalog
        .write_immediate(|tx| txns::abort_txn_tx(tx, "txn-1", NOW + 3))
        .unwrap();
    assert!(moved);
    // already terminal: no second move
    let again = catalog
        .write_immediate(|tx| txns::abort_txn_tx(tx, "txn-1", NOW + 4))
        .unwrap();
    assert!(!again);
    assert!(
        catalog
            .read_with(|conn| txns::open_txn_ids(conn, 10))
            .unwrap()
            .is_empty()
    );

    // the slot is free once the first transaction is terminal
    begin(&mut catalog, "txn-2", "s3drive/data/a", 0).unwrap();
    let state = catalog
        .read_with(|conn| txns::txn_state(conn, "txn-2"))
        .unwrap();
    assert_eq!(state, Some(TxnState::Prepare));
    assert_eq!(
        catalog
            .read_with(|conn| txns::txn_chunks(conn, "txn-2"))
            .unwrap()
            .len(),
        0
    );
}

#[test]
fn mark_commit_and_complete_and_the_atomic_generation_commit() {
    let mut catalog = catalog();
    begin(&mut catalog, "txn-1", "s3drive/data/a", 0).unwrap();
    for next in [TxnState::Generate, TxnState::Upload, TxnState::Verify] {
        catalog
            .write_immediate(|tx| txns::advance_txn(tx, "txn-1", next, NOW + 1))
            .unwrap();
    }
    txns::mark_txn_commit_in(
        &mut catalog,
        "txn-1",
        ".s3drive/chunks/manifests/r/1.cbor",
        SHA,
        0,
        NOW + 2,
    )
    .unwrap();
    let row = catalog
        .read_with(|conn| txns::txn_get(conn, "txn-1"))
        .unwrap()
        .unwrap();
    assert_eq!(row.state, TxnState::Commit);
    assert_eq!(row.manifest_sha256.as_deref(), Some(SHA));

    let commit = GenerationCommit {
        file_key: "s3drive/data/a".to_owned(),
        file_ref: FileRef::of_key("s3drive/data/a"),
        base_generation: 0,
        manifest_key: ".s3drive/chunks/manifests/r/1.cbor".to_owned(),
        manifest_sha256: SHA.to_owned(),
        size: 0,
        chunk_size: 16,
        head_etag: Some("\"e1\"".to_owned()),
        refs: Vec::new(),
        now_ms: NOW + 3,
    };
    let complete = TxnComplete {
        txn_id: "txn-1",
        control_etag: Some("\"e1\""),
        now_ms: NOW + 3,
    };
    let outcome = txns::commit_transaction(&mut catalog, commit.clone(), &complete).unwrap();
    assert_eq!(outcome.generation, 1);
    assert_eq!(outcome.seq, 1);
    assert!(!outcome.replayed);

    // replay of the same generation + complete answers replayed and writes nothing
    let replay = txns::commit_transaction(&mut catalog, commit, &complete).unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.seq, 1);

    let row = catalog
        .read_with(|conn| txns::txn_get(conn, "txn-1"))
        .unwrap()
        .unwrap();
    assert_eq!(row.state, TxnState::Complete);
    assert_eq!(row.control_etag.as_deref(), Some("\"e1\""));
    let recent = catalog
        .read_with(|conn| txns::recent_complete_txns(conn, 10))
        .unwrap();
    assert_eq!(recent.len(), 1);
    assert_eq!(recent[0].id, "txn-1");
}

#[test]
fn a_corrupt_state_spelling_is_the_catalog_refusal() {
    let mut catalog = catalog();
    begin(&mut catalog, "txn-1", "s3drive/data/a", 0).unwrap();
    catalog
        .write::<(), rusqlite::Error>(|tx| {
            tx.execute_batch("PRAGMA ignore_check_constraints = ON;")?;
            tx.execute(
                "UPDATE chunk_transactions SET state = 'flying' WHERE id = ?1",
                params!["txn-1"],
            )?;
            tx.execute_batch("PRAGMA ignore_check_constraints = OFF;")?;
            Ok(())
        })
        .unwrap();
    let error = catalog
        .read_with(|conn| txns::txn_state(conn, "txn-1"))
        .unwrap_err();
    match error {
        TxnTableError::Catalog(s3drive_catalog::pool::CatalogError::CorruptRow {
            table, ..
        }) => assert_eq!(table, "chunk_transactions"),
        other => panic!("expected CorruptRow, got {other}"),
    }
}
