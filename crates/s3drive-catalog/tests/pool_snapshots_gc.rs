//! Snapshot pins and GC candidates through the public surface: creation and
//! refs over committed generations, the deleting tombstone, and the candidate
//! mark/refresh/unmark/due cycle with its grace and batch bounds.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use rusqlite::{Connection, params};
use s3drive_catalog::pool::gc::{
    GcError, MAX_GC_BATCH, candidate_get, due_candidates, gc_candidates, gc_summary,
    mark_candidate, mark_candidate_tx, refresh_candidate, unmark_candidate,
};
use s3drive_catalog::pool::model::{ChunkId, FileRef, SnapshotState};
use s3drive_catalog::pool::snapshots::{
    NewSnapshot, NewSnapshotRef, SnapshotError, active_snapshot_refs, create_snapshot,
    new_snapshot_id, snapshot_add_ref, snapshot_delete, snapshot_drop_refs, snapshot_find_by_name,
    snapshot_get, snapshot_list, snapshot_mark_deleting, snapshot_ref_get, snapshot_refs,
};
use s3drive_catalog::pool::{FederationError, PoolCatalog, PoolMeta};
use s3drive_testkit::TestDir;

const NOW: u64 = 1_700_000_000_000;
const SHA_1: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const SHA_2: &str = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
const CHUNK_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const CHUNK_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

struct Fixture {
    catalog: PoolCatalog,
    path: std::path::PathBuf,
    _dir: TestDir,
}

impl Fixture {
    fn new(tag: &str) -> Self {
        let dir = TestDir::new(tag);
        let path = dir.join("catalog.db");
        let catalog = PoolCatalog::open(&path, PoolMeta::new("pool"), NOW).unwrap();
        Self {
            catalog,
            path,
            _dir: dir,
        }
    }

    fn exec(&self, sql: &str, params: impl rusqlite::Params) {
        let conn = Connection::open(&self.path).unwrap();
        conn.pragma_update(None, "foreign_keys", "ON").unwrap();
        conn.execute(sql, params).unwrap();
    }

    /// One member to hold pinned chunks' pieces (`pool` is the pool name the
    /// fixture opens the catalog with).
    fn member(&self) {
        self.exec(
            "INSERT OR IGNORE INTO members(id, provider, endpoint, region, bucket, prefix, mode,
                 weight, capacity_limit, failure_domain, health, lifecycle, health_at_ms,
                 added_at_ms, detached_at_ms)
             VALUES ('m1', 's3', 'https://e.example', 'eu', 'pool', 'p/', 'managed', 1, NULL,
                 'd1', 'healthy', 'attached', NULL, 10, NULL)",
            [],
        );
    }

    /// A ready raw chunk with its one primary piece on `m1`.
    fn ready_raw_chunk(&self, id_text: &str) {
        let id = chunk(id_text);
        self.chunk(id_text);
        let physical = s3drive_catalog::pool::model::canonical_piece_key(&id, None).unwrap();
        let key_digest = s3drive_pool::piece_key_digest("p/", "pool", id_text, None);
        let fingerprint =
            s3drive_pool::member_endpoint_fingerprint("m1", "https://e.example", "pool", "p/");
        self.exec(
            "INSERT INTO chunk_pieces(chunk_id, piece_index, role, member_id, physical_key,
                 key_digest, endpoint_fingerprint, checksum, member_etag, member_size, state,
                 verified_at_ms, written_at_ms)
             VALUES (?1, 0, 'primary', 'm1', ?2, ?3, ?4, 'sha256:AAAA', '\"e1\"', 4, 'present',
                 10, 10)",
            params![id_text, physical, key_digest, fingerprint],
        );
    }

    /// One file with committed generations 1 (`SHA_1`, chunk A) and 2 (`SHA_2`,
    /// chunk B), each complete with its ref and piece.
    fn file_with_generations(&self, key: &str) {
        self.member();
        self.ready_raw_chunk(CHUNK_A);
        self.ready_raw_chunk(CHUNK_B);
        self.exec(
            "INSERT INTO chunk_files(file_key, file_ref, generation, size, chunk_size, state,
                 created_at_ms, modified_at_ms)
             VALUES (?1, ?2, 0, 0, 4, 'live', 10, 10)",
            params![key, FileRef::of_key(key).as_str()],
        );
        for (generation, sha, chunk_id) in [(1_i64, SHA_1, CHUNK_A), (2, SHA_2, CHUNK_B)] {
            self.exec(
                "INSERT INTO chunk_generations(file_key, generation, manifest_key,
                     manifest_sha256, size, chunk_size, chunk_count, parent_generation,
                     created_at_ms)
                 VALUES (?1, ?2, ?3, ?4, 4, 4, 1, NULL, 10)",
                params![
                    key,
                    generation,
                    format!(".s3drive/chunks/manifests/r/{generation}.cbor"),
                    sha
                ],
            );
            self.exec(
                "INSERT INTO chunk_refs(file_key, generation, chunk_index, chunk_id, size,
                     checksum, encoding, blocks_digest)
                 VALUES (?1, ?2, 0, ?3, 4, 'sha256:AAAA', 'raw', ?4)",
                params![key, generation, chunk_id, "3".repeat(64)],
            );
        }
    }

    fn chunk(&self, id: &str) {
        self.exec(
            "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size, block_digests,
                 ready, created_at_ms)
             VALUES (?1, 4, 'sha256:AAAA', 'raw', 1, 1048576, zeroblob(32), 1, 10)",
            params![id],
        );
    }
}

fn chunk(text: &str) -> ChunkId {
    ChunkId::parse(text).unwrap()
}

fn snapshot(id: &str, name: Option<&str>) -> NewSnapshot {
    NewSnapshot {
        id: id.to_owned(),
        name: name.map(str::to_owned),
        record_key: format!(".s3drive/chunks/snapshots/{id}.json"),
    }
}

fn reference(key: &str, generation: u64, sha: &str) -> NewSnapshotRef {
    NewSnapshotRef {
        file_key: key.to_owned(),
        generation,
        manifest_sha256: sha.to_owned(),
    }
}

#[test]
fn snapshots_create_get_list_and_refuse_duplicates() {
    let mut f = Fixture::new("pool-snapshots-create");
    assert_eq!(new_snapshot_id().len(), 36);

    let created = f
        .catalog
        .write_immediate(|tx| create_snapshot(tx, snapshot("snap-1", Some("before")), NOW))
        .unwrap();
    assert_eq!(created.id, "snap-1");
    assert_eq!(created.name.as_deref(), Some("before"));
    assert_eq!(created.state, SnapshotState::Active);
    assert_eq!(created.record_key, ".s3drive/chunks/snapshots/snap-1.json");
    assert_eq!(created.created_at_ms, NOW);

    let second = f
        .catalog
        .write_immediate(|tx| create_snapshot(tx, snapshot("snap-2", None), NOW + 1))
        .unwrap();
    assert_eq!(second.name, None);

    let got = f
        .catalog
        .read(|conn| snapshot_get(conn, "snap-1"))
        .unwrap()
        .unwrap();
    assert_eq!(got, created);
    assert!(
        f.catalog
            .read(|conn| snapshot_get(conn, "missing"))
            .unwrap()
            .is_none()
    );
    let by_name = f
        .catalog
        .read(|conn| snapshot_find_by_name(conn, "before"))
        .unwrap()
        .unwrap();
    assert_eq!(by_name.id, "snap-1");
    assert!(
        f.catalog
            .read(|conn| snapshot_find_by_name(conn, "nope"))
            .unwrap()
            .is_none()
    );
    let all = f.catalog.read(snapshot_list).unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].id, "snap-1");
    assert_eq!(all[1].id, "snap-2");

    let refused = f
        .catalog
        .write_immediate(|tx| create_snapshot(tx, snapshot("snap-1", None), NOW))
        .unwrap_err();
    assert!(matches!(refused, SnapshotError::DuplicateSnapshot { .. }));
    let refused = f
        .catalog
        .write_immediate(|tx| create_snapshot(tx, snapshot("snap-3", Some("before")), NOW))
        .unwrap_err();
    assert!(matches!(refused, SnapshotError::DuplicateName { .. }));
    let refused = f
        .catalog
        .write_immediate(|tx| create_snapshot(tx, snapshot("bad\nid", None), NOW))
        .unwrap_err();
    assert!(matches!(
        refused,
        SnapshotError::Catalog(FederationError::InvalidKey { .. })
    ));
    // the duplicate refusals wrote nothing
    assert!(
        f.catalog
            .read(|conn| snapshot_get(conn, "snap-3"))
            .unwrap()
            .is_none()
    );
}

#[test]
fn snapshot_refs_pin_only_verified_committed_generations() {
    let mut f = Fixture::new("pool-snapshots-refs");
    f.file_with_generations("s3drive/data/f1");
    f.catalog
        .write_immediate(|tx| create_snapshot(tx, snapshot("snap-1", None), NOW))
        .unwrap();

    let pinned = f
        .catalog
        .write_immediate(|tx| {
            snapshot_add_ref(tx, "snap-1", reference("s3drive/data/f1", 1, SHA_1))
        })
        .unwrap();
    assert_eq!(pinned.snapshot_id, "snap-1");
    assert_eq!(pinned.file_key, "s3drive/data/f1");
    assert_eq!(pinned.generation, 1);
    assert_eq!(pinned.manifest_sha256, SHA_1);

    // repeating the identical ref is idempotent
    let again = f
        .catalog
        .write_immediate(|tx| {
            snapshot_add_ref(tx, "snap-1", reference("s3drive/data/f1", 1, SHA_1))
        })
        .unwrap();
    assert_eq!(again, pinned);

    // a different generation of the same file is a conflict
    let refused = f
        .catalog
        .write_immediate(|tx| {
            snapshot_add_ref(tx, "snap-1", reference("s3drive/data/f1", 2, SHA_2))
        })
        .unwrap_err();
    assert!(matches!(refused, SnapshotError::RefConflict { .. }));

    // the digest is checked against the generation row
    let refused = f
        .catalog
        .write_immediate(|tx| {
            snapshot_add_ref(tx, "snap-1", reference("s3drive/data/other", 1, SHA_1))
        })
        .unwrap_err();
    assert!(matches!(refused, SnapshotError::GenerationNotFound { .. }));
    let refused = f
        .catalog
        .write_immediate(|tx| {
            snapshot_add_ref(tx, "snap-1", reference("s3drive/data/f1", 1, SHA_2))
        })
        .unwrap_err();
    assert!(matches!(refused, SnapshotError::ManifestMismatch { .. }));
    let refused = f
        .catalog
        .write_immediate(|tx| {
            snapshot_add_ref(tx, "snap-1", reference("s3drive/data/f1", 0, SHA_1))
        })
        .unwrap_err();
    assert!(matches!(
        refused,
        SnapshotError::InvalidGeneration { generation: 0 }
    ));
    let refused = f
        .catalog
        .write_immediate(|tx| {
            snapshot_add_ref(tx, "snap-1", reference("s3drive/data/f1", 1, "not-hex"))
        })
        .unwrap_err();
    assert!(matches!(
        refused,
        SnapshotError::Catalog(FederationError::InvalidKey { .. })
    ));
    let refused = f
        .catalog
        .write_immediate(|tx| snapshot_add_ref(tx, "ghost", reference("s3drive/data/f1", 1, SHA_1)))
        .unwrap_err();
    assert!(matches!(refused, SnapshotError::UnknownSnapshot { .. }));
    let refused = f
        .catalog
        .write_immediate(|tx| snapshot_add_ref(tx, "snap-1", reference("bad\nkey", 1, SHA_1)))
        .unwrap_err();
    assert!(matches!(
        refused,
        SnapshotError::Catalog(FederationError::InvalidKey { .. })
    ));

    let refs = f
        .catalog
        .read(|conn| snapshot_refs(conn, "snap-1"))
        .unwrap();
    assert_eq!(refs, vec![pinned.clone()]);
    assert_eq!(
        f.catalog
            .read(|conn| snapshot_ref_get(conn, "snap-1", "s3drive/data/f1"))
            .unwrap(),
        Some(pinned.clone())
    );
    assert_eq!(
        f.catalog.read(active_snapshot_refs).unwrap(),
        vec![pinned.clone()]
    );
    assert!(
        f.catalog
            .read(|conn| snapshot_ref_get(conn, "snap-1", "s3drive/data/other"))
            .unwrap()
            .is_none()
    );
}

#[test]
fn snapshot_deleting_lifecycle_drops_refs_and_refuses_active_delete() {
    let mut f = Fixture::new("pool-snapshots-delete");
    f.file_with_generations("s3drive/data/f1");
    f.catalog
        .write_immediate(|tx| create_snapshot(tx, snapshot("snap-1", Some("keep")), NOW))
        .unwrap();
    f.catalog
        .write_immediate(|tx| {
            snapshot_add_ref(tx, "snap-1", reference("s3drive/data/f1", 1, SHA_1))
        })
        .unwrap();

    // an active snapshot cannot be deleted straight away
    let refused = f
        .catalog
        .write_immediate(|tx| snapshot_delete(tx, "snap-1"))
        .unwrap_err();
    assert!(matches!(refused, SnapshotError::NotDeleting { .. }));

    // mark deleting (idempotent), then no new pins are accepted
    let deleting = f
        .catalog
        .write_immediate(|tx| snapshot_mark_deleting(tx, "snap-1"))
        .unwrap();
    assert_eq!(deleting.state, SnapshotState::Deleting);
    let again = f
        .catalog
        .write_immediate(|tx| snapshot_mark_deleting(tx, "snap-1"))
        .unwrap();
    assert_eq!(again.state, SnapshotState::Deleting);
    let refused = f
        .catalog
        .write_immediate(|tx| {
            snapshot_add_ref(tx, "snap-1", reference("s3drive/data/f1", 2, SHA_2))
        })
        .unwrap_err();
    assert!(matches!(refused, SnapshotError::SnapshotDeleting { .. }));

    // a deleting snapshot no longer pins anything for GC
    assert!(f.catalog.read(active_snapshot_refs).unwrap().is_empty());

    // drop refs (counted), then delete the row
    assert_eq!(
        f.catalog
            .write_immediate(|tx| snapshot_drop_refs(tx, "snap-1"))
            .unwrap(),
        1
    );
    assert_eq!(
        f.catalog
            .write_immediate(|tx| snapshot_drop_refs(tx, "snap-1"))
            .unwrap(),
        0
    );
    assert!(
        f.catalog
            .write_immediate(|tx| snapshot_delete(tx, "snap-1"))
            .unwrap()
    );
    assert!(
        !f.catalog
            .write_immediate(|tx| snapshot_delete(tx, "snap-1"))
            .unwrap()
    );
    assert!(
        f.catalog
            .read(|conn| snapshot_get(conn, "snap-1"))
            .unwrap()
            .is_none()
    );

    let refused = f
        .catalog
        .write_immediate(|tx| snapshot_mark_deleting(tx, "ghost"))
        .unwrap_err();
    assert!(matches!(refused, SnapshotError::UnknownSnapshot { .. }));
    let refused = f
        .catalog
        .write_immediate(|tx| snapshot_drop_refs(tx, "ghost"))
        .unwrap_err();
    assert!(matches!(refused, SnapshotError::UnknownSnapshot { .. }));

    // deleting the row cascades its refs when they were not dropped by hand
    f.catalog
        .write_immediate(|tx| create_snapshot(tx, snapshot("snap-2", None), NOW + 1))
        .unwrap();
    f.catalog
        .write_immediate(|tx| {
            snapshot_add_ref(tx, "snap-2", reference("s3drive/data/f1", 2, SHA_2))
        })
        .unwrap();
    f.catalog
        .write_immediate(|tx| snapshot_mark_deleting(tx, "snap-2"))
        .unwrap();
    assert!(
        f.catalog
            .write_immediate(|tx| snapshot_delete(tx, "snap-2"))
            .unwrap()
    );
    assert!(
        f.catalog
            .read(|conn| snapshot_refs(conn, "snap-2"))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn a_refused_ref_insert_rolls_back() {
    let mut f = Fixture::new("pool-snapshots-rollback");
    f.file_with_generations("s3drive/data/f1");
    f.catalog
        .write_immediate(|tx| create_snapshot(tx, snapshot("snap-1", None), NOW))
        .unwrap();
    let refused = f.catalog.write_immediate(|tx| {
        snapshot_add_ref(tx, "snap-1", reference("s3drive/data/f1", 1, SHA_1))?;
        Err::<(), SnapshotError>(SnapshotError::UnknownSnapshot {
            snapshot_id: "test".to_owned(),
        })
    });
    assert!(refused.is_err());
    assert!(
        f.catalog
            .read(|conn| snapshot_refs(conn, "snap-1"))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn gc_candidates_mark_refresh_unmark_and_summarise() {
    let mut f = Fixture::new("pool-gc-mark");
    f.chunk(CHUNK_A);
    f.chunk(CHUNK_B);

    let marked = f
        .catalog
        .write_immediate(|tx| mark_candidate_tx(tx, &chunk(CHUNK_A), 100, NOW))
        .unwrap();
    assert_eq!(marked.chunk_id.as_str(), CHUNK_A);
    assert_eq!(marked.marked_at_ms, NOW);
    assert_eq!(marked.last_check_ms, None);
    assert_eq!(marked.attempts, 0);
    assert_eq!(marked.bytes_estimate, 100);

    // re-marking updates the estimate but keeps the original mark time
    let remarked = f
        .catalog
        .write_immediate(|tx| mark_candidate_tx(tx, &chunk(CHUNK_A), 250, NOW + 500))
        .unwrap();
    assert_eq!(remarked.marked_at_ms, NOW, "grace runs from the first mark");
    assert_eq!(remarked.bytes_estimate, 250);

    // a second chunk, marked later: list is oldest first
    f.catalog
        .write_immediate(|tx| mark_candidate_tx(tx, &chunk(CHUNK_B), 75, NOW + 1_000))
        .unwrap();
    let all = f.catalog.read(gc_candidates).unwrap();
    let ids: Vec<&str> = all.iter().map(|row| row.chunk_id.as_str()).collect();
    assert_eq!(ids, vec![CHUNK_A, CHUNK_B]);

    let summary = f.catalog.read(gc_summary).unwrap();
    assert_eq!(summary.candidates, 2);
    assert_eq!(summary.bytes_estimate, 325);

    // refresh bumps attempts and records the check time, never touching the mark
    let refreshed = f
        .catalog
        .write_immediate(|tx| refresh_candidate(tx, &chunk(CHUNK_A), NOW + 2_000))
        .unwrap()
        .unwrap();
    assert_eq!(refreshed.last_check_ms, Some(NOW + 2_000));
    assert_eq!(refreshed.attempts, 1);
    assert_eq!(refreshed.marked_at_ms, NOW);
    // the clamped counter never wraps into a corrupt row
    f.exec(
        "UPDATE chunk_gc_candidates SET attempts = ?2 WHERE chunk_id = ?1",
        params![CHUNK_A, i64::from(u32::MAX)],
    );
    let clamped = f
        .catalog
        .write_immediate(|tx| refresh_candidate(tx, &chunk(CHUNK_A), NOW + 2_500))
        .unwrap()
        .unwrap();
    assert_eq!(clamped.attempts, u32::MAX);

    // unmark is idempotent
    assert!(
        f.catalog
            .write_immediate(|tx| unmark_candidate(tx, &chunk(CHUNK_A)))
            .unwrap()
    );
    assert!(
        !f.catalog
            .write_immediate(|tx| unmark_candidate(tx, &chunk(CHUNK_A)))
            .unwrap()
    );
    assert!(
        f.catalog
            .read_with(|conn| candidate_get(conn, &chunk(CHUNK_A)))
            .unwrap()
            .is_none()
    );
    // refreshing a chunk that is not a candidate answers None, not an error
    let none = f
        .catalog
        .write_immediate(|tx| refresh_candidate(tx, &chunk(CHUNK_A), NOW + 3_000))
        .unwrap();
    assert!(none.is_none());

    // an unknown chunk cannot be marked
    let refused = f
        .catalog
        .write_immediate(|tx| mark_candidate_tx(tx, &chunk("9".repeat(64).as_str()), 1, NOW))
        .unwrap_err();
    assert!(matches!(refused, GcError::UnknownChunk { .. }));

    let summary = f.catalog.read(gc_summary).unwrap();
    assert_eq!(summary.candidates, 1);
    assert_eq!(summary.bytes_estimate, 75);

    // deleting the chunk row cascades its candidate
    f.catalog
        .write(|tx| {
            tx.execute("DELETE FROM chunks WHERE id = ?1", params![CHUNK_B])?;
            Ok::<(), FederationError>(())
        })
        .unwrap();
    assert!(f.catalog.read(gc_candidates).unwrap().is_empty());
}

#[test]
fn due_candidates_respect_grace_future_stamps_and_batch_bounds() {
    let f = Fixture::new("pool-gc-due");
    f.chunk(CHUNK_A);
    f.chunk(CHUNK_B);
    let chunk_c = "c".repeat(64);
    f.chunk(&chunk_c);

    // marked 1000 ms ago, 100 ms ago, and 100 ms in the future
    f.exec(
        "INSERT INTO chunk_gc_candidates(chunk_id, marked_at_ms, bytes_estimate)
         VALUES (?1, ?2, 10), (?3, ?4, 20), (?5, ?6, 30)",
        params![
            CHUNK_A,
            (NOW - 1_000) as i64,
            CHUNK_B,
            (NOW - 100) as i64,
            chunk_c,
            (NOW + 100) as i64
        ],
    );

    // grace 1000: cutoff = NOW - 1000; the exactly-due mark is included
    let due = f
        .catalog
        .read_with(|conn| due_candidates(conn, NOW, 1_000, 10))
        .unwrap();
    let ids: Vec<&str> = due.iter().map(|row| row.chunk_id.as_str()).collect();
    assert_eq!(ids, vec![CHUNK_A]);

    // grace 0: cutoff = NOW; both past marks are due, the future stamp is not
    let due = f
        .catalog
        .read_with(|conn| due_candidates(conn, NOW, 0, 10))
        .unwrap();
    let ids: Vec<&str> = due.iter().map(|row| row.chunk_id.as_str()).collect();
    assert_eq!(ids, vec![CHUNK_A, CHUNK_B]);

    // bounded batch: limit 1 returns the oldest only
    let due = f
        .catalog
        .read_with(|conn| due_candidates(conn, NOW, 0, 1))
        .unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].chunk_id.as_str(), CHUNK_A);

    for bad in [0, MAX_GC_BATCH + 1] {
        let refused = f
            .catalog
            .read_with(|conn| due_candidates(conn, NOW, 0, bad))
            .unwrap_err();
        assert!(matches!(refused, GcError::InvalidBatch { .. }));
    }
}

#[test]
fn a_marked_candidate_with_the_connection_api_is_the_same_row() {
    let mut f = Fixture::new("pool-gc-connection");
    f.chunk(CHUNK_A);
    f.catalog
        .write(|tx| {
            mark_candidate(tx, &chunk(CHUNK_A), 5, NOW)?;
            Ok::<(), GcError>(())
        })
        .unwrap();
    let row = f
        .catalog
        .read_with(|conn| candidate_get(conn, &chunk(CHUNK_A)))
        .unwrap()
        .unwrap();
    assert_eq!(row.bytes_estimate, 5);
    assert_eq!(row.marked_at_ms, NOW);
}
