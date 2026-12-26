//! File rows, generations, refs and `commit_generation` through the public
//! catalog surface: the base-generation check, atomic rollback, replay,
//! tombstones and resurrection, reachability for GC and the keyset listing.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::PathBuf;

use rusqlite::params;
use s3drive_catalog::pool::{
    Checksum, ChunkEncoding, ChunkId, CommitOutcome, FederationError, FileListPage, FileListQuery,
    FileRef, FileState, FileTombstone, FilesError, GenerationCommit, NewChunkRef, PoolCatalog,
    PoolMeta, TombstoneOutcome, commit_generation, file_get, file_revision, generation_get,
    list_live_files, reachable_chunks, refs_of_generation, tombstone_file,
};
use s3drive_testkit::TestDir;

const BLOCK: u64 = 1_048_576;

/// 64 lowercase hex for a test object: a two-digit tag plus a counter.
fn hex64(tag: u8, n: u64) -> String {
    format!("{tag:02x}{n:062x}")
}

fn chunk_id(n: u64) -> String {
    hex64(0xaa, n)
}

fn file_ref(n: u64) -> FileRef {
    FileRef::parse(&hex64(0xbb, n)).unwrap()
}

fn sha(n: u64) -> String {
    hex64(0xc0, n)
}

fn blocks_digest(n: u64) -> String {
    hex64(0xdd, n)
}

struct Fixture {
    catalog: PoolCatalog,
    path: PathBuf,
    _dir: TestDir,
}

impl Fixture {
    fn new(tag: &str) -> Self {
        let dir = TestDir::new(tag);
        let path = dir.join("catalog.db");
        let mut catalog = PoolCatalog::open(&path, PoolMeta::new("test-pool"), 1_000).unwrap();
        for (index, (id, domain)) in [("aws", "aws-eu"), ("gcs", "gcs-us"), ("b2", "b2-eu")]
            .into_iter()
            .enumerate()
        {
            let endpoint = format!("https://{id}.example");
            let prefix = format!("data/{id}/");
            catalog
                .write_immediate(|tx| {
                    tx.execute(
                        "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode,
                             weight, capacity_limit, failure_domain, health, lifecycle,
                             health_at_ms, added_at_ms, detached_at_ms)
                         VALUES (?1, 's3', ?2, 'eu-west-1', 'pool', ?3, 'managed', 1, NULL, ?4,
                             'healthy', 'attached', NULL, ?5, NULL)",
                        params![id, endpoint, prefix, domain, 10 + index as i64],
                    )?;
                    Ok::<_, FederationError>(())
                })
                .unwrap();
        }
        Self {
            catalog,
            path,
            _dir: dir,
        }
    }

    /// A second connection on the same file, for the concurrency checks.
    fn second(&self) -> PoolCatalog {
        PoolCatalog::open(&self.path, PoolMeta::new("test-pool"), 1_000).unwrap()
    }

    fn insert_chunk(&mut self, n: u64, size: u64, encoding: &str, copies: u32) {
        let digests = vec![0xAB_u8; ((size.div_ceil(BLOCK)) * 32) as usize];
        self.catalog
            .write_immediate(|tx| {
                tx.execute(
                    "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size,
                         block_digests, ready, created_at_ms)
                     VALUES (?1, ?2, 'sha256:AAAA', ?3, ?4, 1048576, ?5, 1, 10)",
                    params![
                        chunk_id(n),
                        i64::try_from(size).unwrap(),
                        encoding,
                        i64::from(copies),
                        digests
                    ],
                )?;
                Ok::<_, FederationError>(())
            })
            .unwrap();
    }

    fn commit(&mut self, commit: GenerationCommit) -> Result<CommitOutcome, FilesError> {
        self.catalog
            .write_immediate(|tx| commit_generation(tx, commit.clone()))
    }

    fn tombstone(&mut self, tombstone: FileTombstone) -> Result<TombstoneOutcome, FilesError> {
        self.catalog
            .write_immediate(|tx| tombstone_file(tx, tombstone))
    }

    fn seq(&self) -> u64 {
        self.catalog.pool_state().unwrap().seq
    }
}

/// A ref to a raw chunk inserted with `insert_chunk(..., "raw", 1)`.
fn raw_ref(index: u64, chunk: u64, size: u64) -> NewChunkRef {
    NewChunkRef {
        chunk_index: index,
        chunk_id: ChunkId::parse(&chunk_id(chunk)).unwrap(),
        size,
        checksum: Checksum::parse("sha256:AAAA").unwrap(),
        encoding: ChunkEncoding::Raw,
        blocks_digest: blocks_digest(chunk),
    }
}

fn commit_for(
    key: &str,
    ref_id: u64,
    manifest: u64,
    base: u64,
    size: u64,
    refs: Vec<NewChunkRef>,
    now_ms: u64,
) -> GenerationCommit {
    let generation = base + 1;
    GenerationCommit {
        file_key: key.to_owned(),
        file_ref: FileRef::of_key(key),
        base_generation: base,
        manifest_key: format!("s3drive/chunks/manifests/{ref_id}/{generation:020}.cbor"),
        manifest_sha256: sha(manifest),
        size,
        chunk_size: 4 * BLOCK,
        head_etag: Some(format!("\"head-{generation}\"")),
        refs,
        now_ms,
    }
}

fn query(catalog: &PoolCatalog, query: FileListQuery<'_>) -> FileListPage {
    catalog.read(|conn| list_live_files(conn, &query)).unwrap()
}

#[test]
fn first_commit_writes_file_generation_refs_and_seq_atomically() {
    let mut f = Fixture::new("pool-files-first");
    f.insert_chunk(1, 1024, "raw", 1);
    f.insert_chunk(2, 2048, "raw", 1);
    let commit = commit_for(
        "s3drive/data/a",
        1,
        1,
        0,
        3072,
        vec![raw_ref(0, 1, 1024), raw_ref(1, 2, 2048)],
        5_000,
    );
    let outcome = f.commit(commit.clone()).unwrap();
    assert_eq!(outcome.file_key, "s3drive/data/a");
    assert_eq!(outcome.generation, 1);
    assert_eq!(outcome.previous_generation, 0);
    assert!(outcome.created);
    assert!(!outcome.resurrected);
    assert!(!outcome.replayed);
    assert_eq!(outcome.seq, 1);
    assert_eq!(outcome.refs, 2);
    assert_eq!(
        outcome.revision,
        format!("c1-{}", &commit.manifest_sha256[..16])
    );

    let stored = f
        .catalog
        .read(|conn| Ok(file_get(conn, "s3drive/data/a")?.unwrap()))
        .unwrap();
    assert_eq!(stored.generation, 1);
    assert_eq!(stored.size, 3072);
    assert_eq!(stored.chunk_size, 4 * BLOCK);
    assert_eq!(stored.state, FileState::Live);
    assert_eq!(
        stored.manifest_sha256.as_deref(),
        Some(commit.manifest_sha256.as_str())
    );
    assert_eq!(stored.head_etag.as_deref(), Some("\"head-1\""));
    assert_eq!(stored.created_at_ms, 5_000);
    assert_eq!(stored.modified_at_ms, 5_000);
    assert_eq!(stored.deleted_at_ms, None);

    let generation = f
        .catalog
        .read(|conn| Ok(generation_get(conn, "s3drive/data/a", 1)?.unwrap()))
        .unwrap();
    assert_eq!(generation.generation, 1);
    assert_eq!(generation.parent_generation, None);
    assert_eq!(generation.chunk_count, 2);
    assert_eq!(generation.size, 3072);
    assert_eq!(generation.created_at_ms, 5_000);
    assert_eq!(generation.manifest_key, commit.manifest_key);

    let refs = f
        .catalog
        .read(|conn| refs_of_generation(conn, "s3drive/data/a", 1))
        .unwrap();
    assert_eq!(refs.len(), 2);
    assert_eq!(refs[0].chunk_index, 0);
    assert_eq!(refs[0].chunk_id.as_str(), chunk_id(1));
    assert_eq!(refs[1].chunk_index, 1);
    assert_eq!(refs[1].chunk_id.as_str(), chunk_id(2));
    assert_eq!(refs[1].size, 2048);

    let state = f.catalog.pool_state().unwrap();
    assert_eq!(state.seq, 1);
    assert_eq!(state.updated_at_ms, 5_000);

    // the old whole-object tables stay untouched by a chunk commit
    let legacy: i64 = f
        .catalog
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT (SELECT COUNT(*) FROM objects) + (SELECT COUNT(*) FROM locations)",
                [],
                |row| row.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(legacy, 0);

    let reachable = f.catalog.read(reachable_chunks).unwrap();
    assert_eq!(reachable.len(), 2);
    assert!(reachable.contains(&ChunkId::parse(&chunk_id(1)).unwrap()));
    assert!(reachable.contains(&ChunkId::parse(&chunk_id(2)).unwrap()));
}

#[test]
fn generations_grow_with_parent_and_only_the_current_one_is_reachable() {
    let mut f = Fixture::new("pool-files-generations");
    for n in 1..=3 {
        f.insert_chunk(n, 1000, "raw", 1);
    }
    f.commit(commit_for(
        "s3drive/data/a",
        1,
        1,
        0,
        2000,
        vec![raw_ref(0, 1, 1000), raw_ref(1, 2, 1000)],
        5_000,
    ))
    .unwrap();
    let second = f
        .commit(commit_for(
            "s3drive/data/a",
            1,
            2,
            1,
            2000,
            vec![raw_ref(0, 1, 1000), raw_ref(1, 3, 1000)],
            6_000,
        ))
        .unwrap();
    assert_eq!(second.generation, 2);
    assert_eq!(second.previous_generation, 1);
    assert!(!second.created);
    assert!(!second.resurrected);
    assert!(!second.replayed);
    assert_eq!(second.seq, 2);

    let row = f
        .catalog
        .read(|conn| Ok(file_get(conn, "s3drive/data/a")?.unwrap()))
        .unwrap();
    assert_eq!(row.generation, 2);
    assert_eq!(row.created_at_ms, 5_000, "a second commit keeps created_at");
    assert_eq!(row.modified_at_ms, 6_000);

    let gen2 = f
        .catalog
        .read(|conn| Ok(generation_get(conn, "s3drive/data/a", 2)?.unwrap()))
        .unwrap();
    assert_eq!(gen2.parent_generation, Some(1));
    assert_eq!(gen2.chunk_count, 2);
    // the old generation and its refs are kept
    assert!(
        f.catalog
            .read(|conn| generation_get(conn, "s3drive/data/a", 1))
            .unwrap()
            .is_some()
    );
    let old_refs = f
        .catalog
        .read(|conn| refs_of_generation(conn, "s3drive/data/a", 1))
        .unwrap();
    assert_eq!(old_refs.len(), 2);
    assert_eq!(old_refs[1].chunk_id.as_str(), chunk_id(2));

    let reachable = f.catalog.read(reachable_chunks).unwrap();
    assert!(reachable.contains(&ChunkId::parse(&chunk_id(1)).unwrap()));
    assert!(reachable.contains(&ChunkId::parse(&chunk_id(3)).unwrap()));
    assert!(!reachable.contains(&ChunkId::parse(&chunk_id(2)).unwrap()));
    assert_eq!(f.seq(), 2);
}

#[test]
fn base_generation_conflicts_are_typed_and_write_nothing() {
    let mut f = Fixture::new("pool-files-conflict");
    f.insert_chunk(1, 1000, "raw", 1);
    // committing a file that has no generation yet with a non-zero base is a conflict
    let missing = f
        .commit(commit_for(
            "s3drive/data/new",
            9,
            1,
            1,
            1000,
            vec![raw_ref(0, 1, 1000)],
            5_000,
        ))
        .unwrap_err();
    match missing {
        FilesError::VersionConflict {
            expected, found, ..
        } => {
            assert_eq!(expected, 1);
            assert_eq!(found, 0);
        }
        other => panic!("expected VersionConflict, got {other}"),
    }
    assert_eq!(f.seq(), 0);
    assert!(
        f.catalog
            .read(|conn| file_get(conn, "s3drive/data/new"))
            .unwrap()
            .is_none()
    );

    f.commit(commit_for(
        "s3drive/data/a",
        1,
        1,
        0,
        1000,
        vec![raw_ref(0, 1, 1000)],
        5_000,
    ))
    .unwrap();
    // a second writer still believes the file is at generation 0
    let loser = f
        .commit(commit_for(
            "s3drive/data/a",
            1,
            2,
            0,
            1000,
            vec![raw_ref(0, 1, 1000)],
            6_000,
        ))
        .unwrap_err();
    match loser {
        FilesError::VersionConflict {
            expected, found, ..
        } => {
            assert_eq!(expected, 0);
            assert_eq!(found, 1);
        }
        other => panic!("expected VersionConflict, got {other}"),
    }
    let row = f
        .catalog
        .read(|conn| Ok(file_get(conn, "s3drive/data/a")?.unwrap()))
        .unwrap();
    assert_eq!(row.generation, 1);
    assert_eq!(row.head_etag.as_deref(), Some("\"head-1\""));
    assert_eq!(f.seq(), 1);
    assert!(
        f.catalog
            .read(|conn| generation_get(conn, "s3drive/data/a", 2))
            .unwrap()
            .is_none()
    );

    // a commit with another file_ref for a known key is refused before the base check
    let wrong_ref = GenerationCommit {
        file_ref: file_ref(99),
        ..commit_for(
            "s3drive/data/a",
            1,
            3,
            1,
            1000,
            vec![raw_ref(0, 1, 1000)],
            7_000,
        )
    };
    match f.commit(wrong_ref).unwrap_err() {
        FilesError::FileRefNotDerived {
            given, expected, ..
        } => {
            assert_eq!(expected, FileRef::of_key("s3drive/data/a").to_string());
            assert_eq!(given, file_ref(99).to_string());
        }
        other => panic!("expected FileRefNotDerived, got {other}"),
    }
}

#[test]
fn a_failed_commit_rolls_back_the_whole_transaction() {
    let mut f = Fixture::new("pool-files-rollback");
    f.insert_chunk(1, 1000, "raw", 1);
    let commit = commit_for(
        "s3drive/data/rollback",
        1,
        1,
        0,
        1000,
        vec![raw_ref(0, 1, 1000)],
        5_000,
    );
    let refused = f.catalog.write_immediate(|tx| {
        // the commit itself goes through inside the transaction ...
        let outcome = commit_generation(tx, commit.clone())?;
        assert_eq!(outcome.generation, 1);
        assert_eq!(outcome.seq, 1);
        // ... and something later in the same unit fails: nothing may stick
        Err::<(), _>(FilesError::ConditionNotMet {
            file_key: "\"caller\"".to_owned(),
            reason: "the test said no",
        })
    });
    assert!(refused.is_err());

    assert!(
        f.catalog
            .read(|conn| file_get(conn, "s3drive/data/rollback"))
            .unwrap()
            .is_none()
    );
    assert!(
        f.catalog
            .read(|conn| generation_get(conn, "s3drive/data/rollback", 1))
            .unwrap()
            .is_none()
    );
    assert!(
        f.catalog
            .read(|conn| refs_of_generation(conn, "s3drive/data/rollback", 1))
            .unwrap()
            .is_empty()
    );
    let state = f.catalog.pool_state().unwrap();
    assert_eq!(state.seq, 0, "the seq bump rolled back with the rest");
    assert_eq!(state.updated_at_ms, 1_000);
    assert!(f.catalog.read(reachable_chunks).unwrap().is_empty());
}

#[test]
fn repeating_the_exact_commit_is_idempotent() {
    let mut f = Fixture::new("pool-files-replay");
    f.insert_chunk(1, 1000, "raw", 1);
    let commit = commit_for(
        "s3drive/data/a",
        1,
        1,
        0,
        1000,
        vec![raw_ref(0, 1, 1000)],
        5_000,
    );
    let first = f.commit(commit.clone()).unwrap();
    assert!(!first.replayed);
    assert_eq!(first.seq, 1);

    let again = f.commit(commit.clone()).unwrap();
    assert!(again.replayed);
    assert_eq!(again.generation, 1);
    assert_eq!(again.previous_generation, 0);
    assert_eq!(again.revision, first.revision);
    assert_eq!(again.seq, 1, "a replay bumps nothing");
    let state = f.catalog.pool_state().unwrap();
    assert_eq!(state.seq, 1);
    assert_eq!(state.updated_at_ms, 5_000);
    let count: i64 = f
        .catalog
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT COUNT(*) FROM chunk_generations WHERE file_key = 's3drive/data/a'",
                [],
                |row| row.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(count, 1);

    // same base and digest but different refs is not the same commit
    let different_refs = GenerationCommit {
        refs: Vec::new(),
        ..commit.clone()
    };
    assert!(matches!(
        f.commit(different_refs).unwrap_err(),
        FilesError::VersionConflict {
            expected: 0,
            found: 1,
            ..
        }
    ));
    // same base but another manifest digest is a foreign writer's commit
    let different_manifest = GenerationCommit {
        manifest_sha256: sha(2),
        ..commit
    };
    assert!(matches!(
        f.commit(different_manifest).unwrap_err(),
        FilesError::VersionConflict {
            expected: 0,
            found: 1,
            ..
        }
    ));
    assert_eq!(f.seq(), 1);
}

#[test]
fn malformed_refs_and_bad_arguments_are_refused_without_writes() {
    let mut f = Fixture::new("pool-files-refs");
    f.insert_chunk(1, 1000, "raw", 1);
    f.insert_chunk(2, 1000, "raw", 1);

    let base = commit_for(
        "s3drive/data/bad",
        1,
        1,
        0,
        1000,
        vec![raw_ref(0, 1, 1000)],
        5_000,
    );

    // ref to a chunk that is not in the catalog
    let mut unknown = base.clone();
    unknown.refs = vec![raw_ref(0, 77, 1000)];
    assert!(matches!(
        f.commit(unknown).unwrap_err(),
        FilesError::ChunkNotFound(id) if id.as_str() == chunk_id(77)
    ));

    // duplicate chunk_index
    let mut duplicate_index = base.clone();
    duplicate_index.refs = vec![raw_ref(0, 1, 1000), raw_ref(0, 2, 1000)];
    assert!(matches!(
        f.commit(duplicate_index).unwrap_err(),
        FilesError::InvalidRef { .. }
    ));

    // index gap (only index 1 while one ref is sent)
    let mut gap = base.clone();
    gap.refs = vec![raw_ref(1, 1, 1000)];
    assert!(matches!(
        f.commit(gap).unwrap_err(),
        FilesError::InvalidRef { .. }
    ));

    // the same chunk referenced twice
    let mut repeated = base.clone();
    repeated.refs = vec![raw_ref(0, 1, 1000), raw_ref(1, 1, 1000)];
    assert!(matches!(
        f.commit(repeated).unwrap_err(),
        FilesError::InvalidRef { .. }
    ));

    // zero-sized ref
    let mut zero = base.clone();
    zero.refs = vec![raw_ref(0, 1, 0)];
    assert!(matches!(
        f.commit(zero).unwrap_err(),
        FilesError::InvalidRef { .. }
    ));

    // digest anchor that is not 64 lowercase hex
    let mut bad_digest = base.clone();
    bad_digest.refs[0].blocks_digest = "NOT-HEX".to_owned();
    assert!(matches!(
        f.commit(bad_digest).unwrap_err(),
        FilesError::InvalidRef { .. }
    ));

    // ref disagrees with the chunk row: size, checksum, encoding
    let mut bad_size = base.clone();
    bad_size.refs[0].size = 999;
    assert!(matches!(
        f.commit(bad_size).unwrap_err(),
        FilesError::InvalidRef { .. }
    ));
    let mut bad_checksum = base.clone();
    bad_checksum.refs[0].checksum = Checksum::parse("sha256:BBBB").unwrap();
    assert!(matches!(
        f.commit(bad_checksum).unwrap_err(),
        FilesError::InvalidRef { .. }
    ));
    let mut bad_encoding = base.clone();
    bad_encoding.refs[0].encoding = ChunkEncoding::Ec42;
    assert!(matches!(
        f.commit(bad_encoding).unwrap_err(),
        FilesError::InvalidRef { .. }
    ));

    // argument refusals from the catalog's own vocabulary
    let mut bad_sha = base.clone();
    bad_sha.manifest_sha256 = "zz".to_owned();
    assert!(matches!(
        f.commit(bad_sha).unwrap_err(),
        FilesError::Catalog(FederationError::InvalidKey {
            field: "manifest_sha256",
            ..
        })
    ));
    let mut zero_chunk_size = base.clone();
    zero_chunk_size.chunk_size = 0;
    assert!(matches!(
        f.commit(zero_chunk_size).unwrap_err(),
        FilesError::InvalidFile { .. }
    ));
    let mut bad_key = base.clone();
    bad_key.file_key = "bad\nkey".to_owned();
    assert!(matches!(
        f.commit(bad_key).unwrap_err(),
        FilesError::Catalog(FederationError::InvalidKey {
            field: "file key",
            ..
        })
    ));
    // the reserved control and chunk prefixes are not logical files (the row
    // mapper rejects them on read, so the writer must refuse them first)
    for reserved in [".s3drive", ".s3drive/heads/x", "s3drive/chunks/r/aa/x"] {
        let mut key = base.clone();
        key.file_key = reserved.to_owned();
        assert!(matches!(
            f.commit(key).unwrap_err(),
            FilesError::Catalog(FederationError::InvalidKey {
                field: "file key",
                ..
            })
        ));
    }
    assert!(matches!(
        f.tombstone(FileTombstone {
            file_key: ".s3drive/heads/x".to_owned(),
            base_generation: 0,
            head_etag: None,
            now_ms: 5_000,
        })
        .unwrap_err(),
        FilesError::Catalog(FederationError::InvalidKey {
            field: "file key",
            ..
        })
    ));
    assert!(matches!(
        f.catalog
            .read(|conn| file_get(conn, "s3drive/chunks/r/aa/x"))
            .unwrap_err(),
        FederationError::InvalidKey {
            field: "file key",
            ..
        }
    ));

    assert_eq!(f.seq(), 0);
    assert!(
        f.catalog
            .read(|conn| file_get(conn, "s3drive/data/bad"))
            .unwrap()
            .is_none()
    );
    assert_eq!(f.catalog.read(reachable_chunks).unwrap().len(), 0);

    // revision spelling
    let expected = format!("c7-{}", &sha(1)[..16]);
    assert_eq!(file_revision(7, &sha(1)).unwrap(), expected);
    assert!(file_revision(0, &sha(1)).is_err());
    assert!(file_revision(1, "zz").is_err());
}

#[test]
fn tombstone_moves_generation_keeps_refs_and_commit_resurrects() {
    let mut f = Fixture::new("pool-files-tombstone");
    f.insert_chunk(1, 1000, "raw", 1);
    f.insert_chunk(2, 500, "raw", 1);
    f.commit(commit_for(
        "s3drive/data/a",
        1,
        1,
        0,
        1000,
        vec![raw_ref(0, 1, 1000)],
        5_000,
    ))
    .unwrap();

    let deleted = f
        .tombstone(FileTombstone {
            file_key: "s3drive/data/a".to_owned(),
            base_generation: 1,
            head_etag: Some("\"head-del\"".to_owned()),
            now_ms: 6_000,
        })
        .unwrap();
    assert_eq!(deleted.generation, 2);
    assert_eq!(deleted.previous_generation, 1);
    assert!(!deleted.replayed);
    assert_eq!(deleted.seq, 2);
    assert_eq!(
        deleted.revision.as_deref(),
        Some(format!("c2-{}", &sha(1)[..16]).as_str())
    );

    let row = f
        .catalog
        .read(|conn| Ok(file_get(conn, "s3drive/data/a")?.unwrap()))
        .unwrap();
    assert_eq!(row.state, FileState::Deleted);
    assert!(row.is_deleted());
    assert_eq!(row.generation, 2);
    assert_eq!(row.deleted_at_ms, Some(6_000));
    assert_eq!(row.modified_at_ms, 6_000);
    assert_eq!(row.created_at_ms, 5_000);
    assert_eq!(row.manifest_sha256.as_deref(), Some(sha(1).as_str()));
    assert_eq!(row.head_etag.as_deref(), Some("\"head-del\""));
    assert_eq!(row.size, 1000);

    // the tombstoned generation has no refs of its own; the old generation stays
    assert!(
        f.catalog
            .read(|conn| refs_of_generation(conn, "s3drive/data/a", 2))
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        f.catalog
            .read(|conn| refs_of_generation(conn, "s3drive/data/a", 1))
            .unwrap()
            .len(),
        1
    );
    // a live file's deleted generation is not reachable
    assert!(f.catalog.read(reachable_chunks).unwrap().is_empty());

    // unknown file, stale base and a second delete of the tombstone are refused
    assert!(matches!(
        f.tombstone(FileTombstone {
            file_key: "s3drive/data/never".to_owned(),
            base_generation: 0,
            head_etag: None,
            now_ms: 6_100,
        })
        .unwrap_err(),
        FilesError::FileNotFound { .. }
    ));
    assert!(matches!(
        f.tombstone(FileTombstone {
            file_key: "s3drive/data/a".to_owned(),
            base_generation: 0,
            head_etag: None,
            now_ms: 6_100,
        })
        .unwrap_err(),
        FilesError::VersionConflict {
            expected: 0,
            found: 2,
            ..
        }
    ));
    assert!(matches!(
        f.tombstone(FileTombstone {
            file_key: "s3drive/data/a".to_owned(),
            base_generation: 2,
            head_etag: None,
            now_ms: 6_100,
        })
        .unwrap_err(),
        FilesError::ConditionNotMet { .. }
    ));
    // the exact same tombstone is a replay: nothing moves, seq stays
    let replay = f
        .tombstone(FileTombstone {
            file_key: "s3drive/data/a".to_owned(),
            base_generation: 1,
            head_etag: Some("\"head-del\"".to_owned()),
            now_ms: 6_200,
        })
        .unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.generation, 2);
    assert_eq!(replay.seq, 2);
    assert_eq!(f.seq(), 2);

    // a commit with base at the tombstone generation brings the file back
    let back = f
        .commit(commit_for(
            "s3drive/data/a",
            1,
            2,
            2,
            500,
            vec![raw_ref(0, 2, 500)],
            7_000,
        ))
        .unwrap();
    assert_eq!(back.generation, 3);
    assert_eq!(back.previous_generation, 2);
    assert!(back.resurrected);
    assert!(!back.created);
    assert_eq!(back.seq, 3);
    let row = f
        .catalog
        .read(|conn| Ok(file_get(conn, "s3drive/data/a")?.unwrap()))
        .unwrap();
    assert_eq!(row.state, FileState::Live);
    assert_eq!(row.deleted_at_ms, None);
    assert_eq!(row.generation, 3);
    assert_eq!(row.manifest_sha256.as_deref(), Some(sha(2).as_str()));
    let gen3 = f
        .catalog
        .read(|conn| Ok(generation_get(conn, "s3drive/data/a", 3)?.unwrap()))
        .unwrap();
    assert_eq!(gen3.parent_generation, Some(2));
    let reachable = f.catalog.read(reachable_chunks).unwrap();
    assert!(reachable.contains(&ChunkId::parse(&chunk_id(2)).unwrap()));
    assert!(!reachable.contains(&ChunkId::parse(&chunk_id(1)).unwrap()));
}

#[test]
fn reachability_counts_snapshots_open_txns_and_open_uploads() {
    let mut f = Fixture::new("pool-files-reachable");
    for n in 1..=5 {
        f.insert_chunk(n, 100, "raw", 1);
    }
    // gen1 references chunk 1; gen2 references chunk 2
    f.commit(commit_for(
        "s3drive/data/a",
        1,
        1,
        0,
        100,
        vec![raw_ref(0, 1, 100)],
        5_000,
    ))
    .unwrap();
    f.commit(commit_for(
        "s3drive/data/a",
        1,
        2,
        1,
        100,
        vec![raw_ref(0, 2, 100)],
        6_000,
    ))
    .unwrap();

    let ids = |values: &[u64]| -> std::collections::HashSet<ChunkId> {
        values
            .iter()
            .map(|n| ChunkId::parse(&chunk_id(*n)).unwrap())
            .collect()
    };

    // only the current live generation is reachable
    assert_eq!(f.catalog.read(reachable_chunks).unwrap(), ids(&[2]));

    f.catalog
        .write_immediate(|tx| {
            // an active snapshot pinning generation 1 keeps chunk 1 alive
            tx.execute(
                "INSERT INTO chunk_snapshots(id, name, state, record_key, created_at_ms)
                 VALUES ('snap-1', 'pin', 'active', 's3drive/chunks/snapshots/snap-1.json', 10)",
                [],
            )?;
            tx.execute(
                "INSERT INTO chunk_snapshot_refs(snapshot_id, file_key, generation, manifest_sha256)
                 VALUES ('snap-1', 's3drive/data/a', 1, ?1)",
                params![sha(1)],
            )?;
            // a deleting snapshot does not pin anything
            tx.execute(
                "INSERT INTO chunk_snapshots(id, name, state, record_key, created_at_ms)
                 VALUES ('snap-2', NULL, 'deleting', 's3drive/chunks/snapshots/snap-2.json', 10)",
                [],
            )?;
            tx.execute(
                "INSERT INTO chunk_snapshot_refs(snapshot_id, file_key, generation, manifest_sha256)
                 VALUES ('snap-2', 's3drive/data/a', 1, ?1)",
                params![sha(1)],
            )?;
            // a chunk referenced by an open transaction is reachable
            tx.execute(
                "INSERT INTO chunk_transactions(id, kind, file_key, file_ref, upload_id,
                     base_generation, new_generation, state, chunk_size, size, manifest_key,
                     manifest_sha256, control_etag, detail, created_at_ms, touched_at_ms)
                 VALUES ('txn-open', 'put', 's3drive/data/b', ?1, NULL, 0, 1, 'upload', 4, 100,
                     NULL, NULL, NULL, NULL, 10, 20)",
                params![FileRef::of_key("s3drive/data/b").as_str()],
            )?;
            tx.execute(
                "INSERT INTO chunk_txn_chunks(txn_id, chunk_index, chunk_id, size, checksum,
                     encoding, copies, state)
                 VALUES ('txn-open', 0, ?1, 100, 'sha256:AAAA', 'raw', 1, 'uploaded')",
                params![chunk_id(3)],
            )?;
            // a finished transaction pins nothing
            tx.execute(
                "INSERT INTO chunk_transactions(id, kind, file_key, file_ref, upload_id,
                     base_generation, new_generation, state, chunk_size, size, manifest_key,
                     manifest_sha256, control_etag, detail, created_at_ms, touched_at_ms)
                 VALUES ('txn-done', 'put', 's3drive/data/c', ?1, NULL, 0, 1, 'aborted', 4, 100,
                     NULL, NULL, NULL, NULL, 10, 20)",
                params![FileRef::of_key("s3drive/data/c").as_str()],
            )?;
            tx.execute(
                "INSERT INTO chunk_txn_chunks(txn_id, chunk_index, chunk_id, size, checksum,
                     encoding, copies, state)
                 VALUES ('txn-done', 0, ?1, 100, 'sha256:AAAA', 'raw', 1, 'planned')",
                params![chunk_id(4)],
            )?;
            // an open upload keeps its chunk; a completed upload does not
            tx.execute(
                "INSERT INTO chunk_uploads(upload_id, file_key, file_ref, base_generation,
                     new_generation, base_etag, chunk_size, protection, state, bytes_received,
                     chunks_finalized, spool_dir, created_at_ms, touched_at_ms)
                 VALUES ('chk1:open', 's3drive/data/d', ?1, 0, 1, NULL, 4, 'single', 'open', 0, 0,
                     NULL, 10, 20)",
                params![FileRef::of_key("s3drive/data/d").as_str()],
            )?;
            tx.execute(
                "INSERT INTO chunk_upload_chunks(upload_id, chunk_index, chunk_id, size, checksum,
                     encoding, copies)
                 VALUES ('chk1:open', 0, ?1, 100, 'sha256:AAAA', 'raw', 1)",
                params![chunk_id(5)],
            )?;
            Ok::<_, FederationError>(())
        })
        .unwrap();

    assert_eq!(
        f.catalog.read(reachable_chunks).unwrap(),
        ids(&[1, 2, 3, 5])
    );
}

#[test]
fn keyset_listing_pages_live_files_with_and_without_delimiter() {
    let mut f = Fixture::new("pool-files-list");
    let keys = ["dir/a", "dir/b", "dir/sub/c", "other/d", "zzz", "dir/dead"];
    for (index, key) in keys.into_iter().enumerate() {
        let n = index as u64 + 1;
        f.commit(commit_for(key, n, n, 0, 100 * n, Vec::new(), 5_000))
            .unwrap();
    }
    f.tombstone(FileTombstone {
        file_key: "dir/dead".to_owned(),
        base_generation: 1,
        head_etag: None,
        now_ms: 6_000,
    })
    .unwrap();

    // top level grouped by "/": dir/, other/ and the entry zzz
    let first = query(
        &f.catalog,
        FileListQuery {
            prefix: "",
            delimiter: Some("/"),
            after_key: None,
            max_keys: 2,
        },
    );
    assert!(first.entries.is_empty());
    assert_eq!(first.common_prefixes, vec!["dir/", "other/"]);
    assert!(first.is_truncated);
    assert_eq!(first.next_after.as_deref(), Some("other/"));

    let second = query(
        &f.catalog,
        FileListQuery {
            prefix: "",
            delimiter: Some("/"),
            after_key: first.next_after.as_deref(),
            max_keys: 2,
        },
    );
    assert_eq!(
        second
            .entries
            .iter()
            .map(|row| row.file_key.as_str())
            .collect::<Vec<_>>(),
        vec!["zzz"]
    );
    assert!(second.common_prefixes.is_empty());
    assert!(!second.is_truncated);
    assert_eq!(second.next_after, None);

    // under dir/: two entries and the sub/ prefix; the tombstone is not listed
    let under = query(
        &f.catalog,
        FileListQuery {
            prefix: "dir/",
            delimiter: Some("/"),
            after_key: None,
            max_keys: 10,
        },
    );
    assert_eq!(
        under
            .entries
            .iter()
            .map(|row| row.file_key.as_str())
            .collect::<Vec<_>>(),
        vec!["dir/a", "dir/b"]
    );
    assert_eq!(under.common_prefixes, vec!["dir/sub/"]);
    assert!(!under.is_truncated);
    assert_eq!(under.entries[0].size, 100);
    assert_eq!(under.entries[0].generation, 1);

    // flat keyset pages over every live file, two per page
    let mut seen = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let page = query(
            &f.catalog,
            FileListQuery {
                prefix: "",
                delimiter: None,
                after_key: after.as_deref(),
                max_keys: 2,
            },
        );
        assert!(page.common_prefixes.is_empty());
        seen.extend(page.entries.iter().map(|row| row.file_key.clone()));
        if !page.is_truncated {
            break;
        }
        after = page.next_after.clone();
    }
    assert_eq!(seen, vec!["dir/a", "dir/b", "dir/sub/c", "other/d", "zzz"]);

    // a prefix with no live files answers an empty page
    let none = query(
        &f.catalog,
        FileListQuery {
            prefix: "missing/",
            delimiter: None,
            after_key: None,
            max_keys: 5,
        },
    );
    assert!(none.entries.is_empty());
    assert_eq!(none.next_after, None);
    assert!(!none.is_truncated);

    // limits and bad arguments are typed refusals
    assert!(
        f.catalog
            .read(|conn| list_live_files(
                conn,
                &FileListQuery {
                    prefix: "",
                    delimiter: None,
                    after_key: None,
                    max_keys: 0,
                }
            ))
            .is_err()
    );
    assert!(
        f.catalog
            .read(|conn| list_live_files(
                conn,
                &FileListQuery {
                    prefix: "",
                    delimiter: None,
                    after_key: None,
                    max_keys: 1_001,
                }
            ))
            .is_err()
    );
    assert!(
        f.catalog
            .read(|conn| list_live_files(
                conn,
                &FileListQuery {
                    prefix: "bad\nprefix",
                    delimiter: None,
                    after_key: None,
                    max_keys: 5,
                }
            ))
            .is_err()
    );
}

#[test]
fn two_connections_commit_one_generation_each_and_the_loser_conflicts() {
    let mut f = Fixture::new("pool-files-twoconn");
    f.insert_chunk(1, 1000, "raw", 1);
    let mut rival = f.second();
    let commit = commit_for(
        "s3drive/data/race",
        1,
        1,
        0,
        1000,
        vec![raw_ref(0, 1, 1000)],
        5_000,
    );
    f.commit(commit.clone()).unwrap();
    // the rival opened its catalog before the commit and tries the same base
    // with its own manifest: a real conflict, not a replay
    let loser = rival
        .write_immediate(|tx| {
            commit_generation(
                tx,
                commit_for(
                    "s3drive/data/race",
                    1,
                    2,
                    0,
                    1000,
                    vec![raw_ref(0, 1, 1000)],
                    5_500,
                ),
            )
        })
        .unwrap_err();
    assert!(matches!(
        loser,
        FilesError::VersionConflict {
            expected: 0,
            found: 1,
            ..
        }
    ));
    // then the rival commits the next generation on top of the winner
    let next = rival
        .write_immediate(|tx| {
            commit_generation(
                tx,
                commit_for(
                    "s3drive/data/race",
                    1,
                    2,
                    1,
                    1000,
                    vec![raw_ref(0, 1, 1000)],
                    7_000,
                ),
            )
        })
        .unwrap();
    assert_eq!(next.generation, 2);
    assert_eq!(next.seq, 2);
    let seen = f
        .catalog
        .read(|conn| Ok(file_get(conn, "s3drive/data/race")?.unwrap()))
        .unwrap();
    assert_eq!(seen.generation, 2);
}
