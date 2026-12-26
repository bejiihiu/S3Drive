//! C5: GC mark and sweep safety - reachability pins, grace, recheck, guarded
//! deletes, orphan metadata and hostile catalog rows.

use std::sync::Arc;

use s3drive_catalog::pool::{
    ChunkId as CatalogChunkId, FileRef as CatalogFileRef, FilesError, GenerationCommit,
    NewChunkRef, commit_generation,
};
use s3drive_core::ReadCondition;
use s3drive_gc::{GcCtx, GcError, GcLimits, GcPlan, GcReport, mark, sweep, sweep_orphan_metadata};
use tokio_util::sync::CancellationToken;

use super::support::*;

fn ctx_parts(
    fx: &Fixture,
) -> (
    Arc<dyn s3drive_gc::PieceDeleter>,
    std::sync::Arc<dyn s3drive_storage::ObjectStore>,
) {
    (
        fx.store.gc_piece_deleter(),
        fx.fleet.control_store().unwrap(),
    )
}

async fn gc_mark(fx: &Fixture, now: u64) -> Result<GcPlan, GcError> {
    let (pieces, control_store) = ctx_parts(fx);
    let ctx = GcCtx {
        catalog: fx.shared.as_ref(),
        pieces,
        control: fx.plane.as_ref(),
        control_store,
    };
    mark(&ctx, now, "hostile", &CancellationToken::new()).await
}

async fn gc_sweep(fx: &Fixture, now: u64, grace_ms: u64) -> Result<GcReport, GcError> {
    let (pieces, control_store) = ctx_parts(fx);
    let ctx = GcCtx {
        catalog: fx.shared.as_ref(),
        pieces,
        control: fx.plane.as_ref(),
        control_store,
    };
    sweep(
        &ctx,
        now,
        grace_ms,
        &GcLimits::default(),
        &CancellationToken::new(),
    )
    .await
}

async fn gc_orphans(fx: &Fixture, now: u64, grace_ms: u64) -> Result<(u64, u64), GcError> {
    let (pieces, control_store) = ctx_parts(fx);
    let ctx = GcCtx {
        catalog: fx.shared.as_ref(),
        pieces,
        control: fx.plane.as_ref(),
        control_store,
    };
    sweep_orphan_metadata(&ctx, now, grace_ms, &CancellationToken::new()).await
}

struct DeadFile {
    chunk_id: String,
    chunk_size: u64,
    physical_key: String,
    generation_sha: String,
}

async fn seed_dead_file(fx: &Fixture, key: &str, seed_data: u8) -> DeadFile {
    let data = content(seed_data, 400);
    let out = fx.put_new(key, data.clone()).await;
    let revision = revision_etag(&out.revision);
    let chunk_id = fx.refs(key).first().unwrap().chunk_id.to_string();
    let row = fx.piece_rows(&chunk_id).remove(0);
    fx.delete_with(key, ReadCondition::new(Some(revision), None))
        .await
        .unwrap();
    let generation_sha = fx
        .sql_string(&format!(
            "SELECT manifest_sha256 FROM chunk_generations WHERE file_key = '{key}' AND generation = 1"
        ))
        .unwrap();
    DeadFile {
        chunk_id,
        chunk_size: data.len() as u64,
        physical_key: row.physical_key,
        generation_sha,
    }
}

#[tokio::test]
async fn gc_sweeps_only_due_unreachable_chunks_and_finishes_idempotently() {
    let fx = Fixture::new("chunk-hostile-gc-basic", &[("only", "d1")]);
    let base = fx.fake.clock().now_ms();
    let live = content(1, 250);
    fx.put_new("data/live.bin", live.clone()).await;
    let dead = seed_dead_file(&fx, "data/dead.bin", 2).await;

    // a foreign object and another control object are never GC's business
    fx.fake
        .member("only")
        .put_external("outside/keep.txt", b"keep me");
    fx.control_put(".s3drive/other/keep.json", b"{}");
    let live_chunk = fx.refs("data/live.bin")[0].chunk_id.to_string();
    let live_key = fx.piece_rows(&live_chunk).remove(0).physical_key;

    let before_used = fx.sql_i64("SELECT indexed_used FROM capacity WHERE member_id = 'only'");
    let plan = gc_mark(&fx, base).await.unwrap();
    assert_eq!(plan.candidates, 1, "{plan:?}");
    assert_eq!(plan.bytes, dead.chunk_size);
    assert_eq!(fx.sql_i64("SELECT COUNT(*) FROM chunk_gc_candidates"), 1);

    // before the grace boundary nothing is touched
    let early = gc_sweep(&fx, base + 999, 1000).await.unwrap();
    assert_eq!(early.swept_chunks, 0);
    assert_eq!(early.deferred, 0);
    assert!(fx.member_object("only", &dead.physical_key).is_some());
    assert!(fx.chunk_row(&dead.chunk_id).is_some());

    // due: the piece is deleted under its recorded etag, then the chunk row
    let report = gc_sweep(&fx, base + 1000, 1000).await.unwrap();
    assert_eq!(report.swept_chunks, 1, "{report:?}");
    assert_eq!(report.swept_pieces, 1, "{report:?}");
    assert_eq!(report.bytes_freed, dead.chunk_size);
    assert_eq!(report.errors, 0);
    assert!(fx.member_object("only", &dead.physical_key).is_none());
    assert!(fx.chunk_row(&dead.chunk_id).is_none());
    assert_eq!(fx.sql_i64("SELECT COUNT(*) FROM chunk_gc_candidates"), 0);
    let after_used = fx.sql_i64("SELECT indexed_used FROM capacity WHERE member_id = 'only'");
    assert_eq!(
        after_used,
        before_used - dead.chunk_size as i64,
        "the ledger drops only with the confirmed delete"
    );

    // live and foreign objects survived
    assert!(fx.member_object("only", &live_key).is_some());
    assert!(fx.chunk_row(&live_chunk).is_some());
    assert_eq!(
        fx.member_object("only", "outside/keep.txt").unwrap(),
        b"keep me".to_vec()
    );
    assert!(fx.control_object(".s3drive/other/keep.json").is_some());

    // every delete the store issued was conditional on the recorded etag
    for entry in fx.hostile("only").delete_logs() {
        assert!(entry.condition.is_some(), "unconditional delete: {entry:?}");
    }

    // a second sweep changes nothing
    let again = gc_sweep(&fx, base + 1000, 1000).await.unwrap();
    assert_eq!(again.swept_chunks, 0);
    assert_eq!(again.swept_pieces, 0);
    assert_eq!(again.deferred, 0);
}

#[tokio::test]
async fn gc_mark_pins_snapshot_open_txn_open_upload_and_open_intent() {
    let sources = ["snapshot", "txn", "upload", "intent"];
    for source in sources {
        let fx = Fixture::new(&format!("chunk-hostile-gc-pin-{source}"), &[("only", "d1")]);
        let base = fx.fake.clock().now_ms();
        let dead = seed_dead_file(&fx, "data/dead.bin", 3).await;
        let upload_id = "chk1:0194f1c2-3d4e-7f60-8a9b-0c1d2e3f4a5b";
        let pin_ref = CatalogFileRef::of_key("data/pin.bin").as_str().to_owned();
        match source {
            "snapshot" => {
                fx.sql_exec(&format!(
                    "INSERT INTO chunk_snapshots(id, name, state, record_key, created_at_ms) \
                     VALUES ('snap-1', NULL, 'active', '.s3drive/chunks/snapshots/snap-1.json', {base})"
                ));
                fx.sql_exec(&format!(
                    "INSERT INTO chunk_snapshot_refs(snapshot_id, file_key, generation, manifest_sha256) \
                     VALUES ('snap-1', 'data/dead.bin', 1, '{}')",
                    dead.generation_sha
                ));
            }
            "txn" => {
                fx.sql_exec(&format!(
                    "INSERT INTO chunk_transactions(id, kind, file_key, file_ref, base_generation, new_generation, \
                     state, chunk_size, size, manifest_sha256, created_at_ms, touched_at_ms) \
                     VALUES ('pin-txn', 'put', 'data/pin.bin', '{pin_ref}', 0, 1, 'upload', {CHUNK_SIZE}, 0, NULL, {base}, {base})"
                ));
                fx.sql_exec(&format!(
                    "INSERT INTO chunk_txn_chunks(txn_id, chunk_index, chunk_id, size, checksum, encoding, copies, state) \
                     SELECT 'pin-txn', 0, id, size, checksum, encoding, copies, 'uploaded' FROM chunks WHERE id = '{}'",
                    dead.chunk_id
                ));
            }
            "upload" => {
                fx.sql_exec(&format!(
                    "INSERT INTO chunk_uploads(upload_id, file_key, file_ref, base_generation, new_generation, \
                     base_etag, chunk_size, protection, state, bytes_received, chunks_finalized, spool_dir, \
                     created_at_ms, touched_at_ms) \
                     VALUES ('{upload_id}', 'data/pin.bin', '{pin_ref}', 0, 1, NULL, {CHUNK_SIZE}, 'single', \
                     'open', 0, 0, NULL, {base}, {base})"
                ));
                fx.sql_exec(&format!(
                    "INSERT INTO chunk_upload_chunks(upload_id, chunk_index, chunk_id, size, checksum, encoding, copies) \
                     SELECT '{upload_id}', 0, id, size, checksum, encoding, copies FROM chunks WHERE id = '{}'",
                    dead.chunk_id
                ));
            }
            "intent" => {
                fx.sql_exec(&format!(
                    "INSERT INTO piece_journal(op, chunk_id, piece_index, dst_member, dst_physical, bytes, checksum, \
                     state, attempts, created_at_ms, touched_at_ms) \
                     SELECT 'write_piece', c.id, 0, p.member_id, p.physical_key, c.size, c.checksum, 'pending', 0, \
                     {base}, {base} FROM chunks c JOIN chunk_pieces p ON p.chunk_id = c.id WHERE c.id = '{}' LIMIT 1",
                    dead.chunk_id
                ));
            }
            _ => unreachable!(),
        }

        let plan = gc_mark(&fx, base).await.unwrap();
        assert_eq!(
            plan.candidates, 0,
            "{source}: a pinned chunk was marked: {plan:?}"
        );
        let report = gc_sweep(&fx, base + 5000, 1000).await.unwrap();
        assert_eq!(report.swept_chunks, 0, "{source}: {report:?}");
        assert!(fx.chunk_row(&dead.chunk_id).is_some(), "{source}");
        assert!(
            fx.member_object("only", &dead.physical_key).is_some(),
            "{source}: pinned object deleted"
        );
    }

    // a pending delete_piece intent does not pin the candidate
    let fx = Fixture::new("chunk-hostile-gc-pin-delete-intent", &[("only", "d1")]);
    let base = fx.fake.clock().now_ms();
    let dead = seed_dead_file(&fx, "data/dead.bin", 4).await;
    fx.sql_exec(&format!(
        "INSERT INTO piece_journal(op, chunk_id, piece_index, src_member, src_physical, src_etag, bytes, checksum, \
         state, attempts, created_at_ms, touched_at_ms) \
         SELECT 'delete_piece', c.id, 0, p.member_id, p.physical_key, p.member_etag, c.size, c.checksum, 'pending', 0, \
         {base}, {base} FROM chunks c JOIN chunk_pieces p ON p.chunk_id = c.id WHERE c.id = '{}' LIMIT 1",
        dead.chunk_id
    ));
    let plan = gc_mark(&fx, base).await.unwrap();
    assert_eq!(plan.candidates, 1, "delete intent must not pin: {plan:?}");
}

#[tokio::test]
async fn gc_recheck_unmarks_a_chunk_that_becomes_reachable_again() {
    // (b) a snapshot pins the candidate between mark and sweep
    let fx = Fixture::new("chunk-hostile-gc-recheck-snapshot", &[("only", "d1")]);
    let base = fx.fake.clock().now_ms();
    let dead = seed_dead_file(&fx, "data/dead.bin", 5).await;
    assert_eq!(gc_mark(&fx, base).await.unwrap().candidates, 1);
    fx.sql_exec(&format!(
        "INSERT INTO chunk_snapshots(id, name, state, record_key, created_at_ms) \
         VALUES ('snap-race', NULL, 'active', '.s3drive/chunks/snapshots/snap-race.json', {base})"
    ));
    fx.sql_exec(&format!(
        "INSERT INTO chunk_snapshot_refs(snapshot_id, file_key, generation, manifest_sha256) \
         VALUES ('snap-race', 'data/dead.bin', 1, '{}')",
        dead.generation_sha
    ));
    let report = gc_sweep(&fx, base + 5000, 1000).await.unwrap();
    assert_eq!(report.protected_again, 1, "{report:?}");
    assert_eq!(report.swept_chunks, 0);
    assert!(fx.chunk_row(&dead.chunk_id).is_some());
    assert!(fx.member_object("only", &dead.physical_key).is_some());
    assert_eq!(fx.sql_i64("SELECT COUNT(*) FROM chunk_gc_candidates"), 0);

    // (a) a new generation published between mark and sweep references the chunk
    let fx = Fixture::new("chunk-hostile-gc-recheck-publish", &[("only", "d1")]);
    let base = fx.fake.clock().now_ms();
    let data = content(6, 400);
    let out = fx.put_new("data/a.bin", data.clone()).await;
    let revision1 = revision_etag(&out.revision);
    let chunk_id = fx.refs("data/a.bin")[0].chunk_id.to_string();
    let chunk_row = fx.chunk_row(&chunk_id).unwrap();
    let physical_key = fx.piece_rows(&chunk_id)[0].physical_key.clone();
    // overwrite with different chunk: the old one becomes unreachable
    fx.put(
        "data/a.bin",
        content(7, 400),
        s3drive_core::WriteCondition::MatchEtag(revision1),
    )
    .await
    .unwrap();
    assert_eq!(gc_mark(&fx, base).await.unwrap().candidates, 1);

    let blocks_digest = fx
        .sql_string(&format!(
            "SELECT blocks_digest FROM chunk_refs WHERE chunk_id = '{}' LIMIT 1",
            chunk_id
        ))
        .unwrap();
    let commit = GenerationCommit {
        file_key: "data/revived.bin".to_owned(),
        file_ref: CatalogFileRef::of_key("data/revived.bin"),
        base_generation: 0,
        manifest_key: ".s3drive/chunks/manifests/revived/1.cbor".to_owned(),
        manifest_sha256: "0".repeat(64),
        size: chunk_row.size,
        chunk_size: CHUNK_SIZE,
        head_etag: None,
        refs: vec![NewChunkRef {
            chunk_index: 0,
            chunk_id: CatalogChunkId::parse(&chunk_id).unwrap(),
            size: chunk_row.size,
            checksum: chunk_row.checksum.clone(),
            encoding: chunk_row.encoding,
            blocks_digest,
        }],
        now_ms: base,
    };
    let outcome = fx
        .shared
        .lock()
        .unwrap()
        .write_immediate(
            |tx| -> Result<
                Result<s3drive_catalog::pool::CommitOutcome, FilesError>,
                rusqlite::Error,
            > { Ok(commit_generation(tx, commit)) },
        )
        .unwrap()
        .unwrap();
    assert_eq!(outcome.generation, 1);

    let report = gc_sweep(&fx, base + 5000, 1000).await.unwrap();
    assert_eq!(report.protected_again, 1, "{report:?}");
    assert_eq!(report.swept_chunks, 0);
    assert!(fx.chunk_row(&chunk_id).is_some());
    assert!(fx.member_object("only", &physical_key).is_some());
}

#[tokio::test]
async fn gc_defers_without_etag_or_conditional_delete_and_on_offline_or_412() {
    // missing etag: defer without calling the deleter at all
    let fx = Fixture::new("chunk-hostile-gc-no-etag", &[("only", "d1")]);
    let base = fx.fake.clock().now_ms();
    let dead = seed_dead_file(&fx, "data/dead.bin", 8).await;
    fx.sql_exec(&format!(
        "UPDATE chunk_pieces SET member_etag = NULL WHERE chunk_id = '{}'",
        dead.chunk_id
    ));
    assert_eq!(gc_mark(&fx, base).await.unwrap().candidates, 1);
    let report = gc_sweep(&fx, base + 5000, 1000).await.unwrap();
    assert_eq!(report.deferred, 1, "{report:?}");
    assert_eq!(report.swept_chunks, 0);
    assert_eq!(fx.hostile("only").delete_calls(), 0);
    assert!(fx.member_object("only", &dead.physical_key).is_some());
    assert!(fx.chunk_row(&dead.chunk_id).is_some());

    // member does not confirm conditional deletes: defer, never call delete
    let plan = MemberPlan::new("only", "d1").conditional_delete(false);
    let fx = Fixture::with_plans(
        "chunk-hostile-gc-no-cond-delete",
        vec![plan],
        small_policy(),
        CHAIN_KEY,
    );
    let base = fx.fake.clock().now_ms();
    let dead = seed_dead_file(&fx, "data/dead.bin", 9).await;
    assert_eq!(gc_mark(&fx, base).await.unwrap().candidates, 1);
    let report = gc_sweep(&fx, base + 5000, 1000).await.unwrap();
    assert_eq!(report.deferred, 1, "{report:?}");
    assert_eq!(fx.hostile("only").delete_calls(), 0);
    assert!(fx.member_object("only", &dead.physical_key).is_some());

    // offline member: deferred, intent stays pending, next sweep reuses it
    let fx = Fixture::new("chunk-hostile-gc-offline", &[("only", "d1")]);
    let base = fx.fake.clock().now_ms();
    let dead = seed_dead_file(&fx, "data/dead.bin", 10).await;
    assert_eq!(gc_mark(&fx, base).await.unwrap().candidates, 1);
    fx.set_delete("only", DeleteMode::Unavailable);
    let report = gc_sweep(&fx, base + 5000, 1000).await.unwrap();
    assert_eq!(report.deferred, 1, "{report:?}");
    assert_eq!(fx.hostile("only").delete_calls(), 1);
    assert!(fx.member_object("only", &dead.physical_key).is_some());
    assert_eq!(
        fx.sql_string(
            "SELECT state FROM piece_journal WHERE op = 'delete_piece' ORDER BY seq DESC LIMIT 1"
        )
        .unwrap(),
        "pending"
    );
    fx.reset_modes("only");
    let report = gc_sweep(&fx, base + 5000, 1000).await.unwrap();
    assert_eq!(report.swept_chunks, 1, "{report:?}");
    assert_eq!(
        fx.sql_i64("SELECT COUNT(*) FROM piece_journal WHERE op = 'delete_piece'"),
        1,
        "the pending delete intent must be reused, not duplicated"
    );
    assert!(fx.member_object("only", &dead.physical_key).is_none());

    // a 412 (changed under the condition) defers and keeps the object
    let fx = Fixture::new("chunk-hostile-gc-changed", &[("only", "d1")]);
    let base = fx.fake.clock().now_ms();
    let dead = seed_dead_file(&fx, "data/dead.bin", 11).await;
    assert_eq!(gc_mark(&fx, base).await.unwrap().candidates, 1);
    fx.set_delete("only", DeleteMode::Changed);
    let report = gc_sweep(&fx, base + 5000, 1000).await.unwrap();
    assert_eq!(report.deferred, 1, "{report:?}");
    assert_eq!(report.errors, 0);
    assert_eq!(fx.hostile("only").delete_calls(), 1);
    assert!(fx.member_object("only", &dead.physical_key).is_some());
    assert!(fx.chunk_row(&dead.chunk_id).is_some());
    assert_eq!(
        fx.sql_string(
            "SELECT state FROM piece_journal WHERE op = 'delete_piece' ORDER BY seq DESC LIMIT 1"
        )
        .unwrap(),
        "failed"
    );
    fx.reset_modes("only");
    let report = gc_sweep(&fx, base + 5000, 1000).await.unwrap();
    assert_eq!(report.swept_chunks, 1, "{report:?}");
    assert_eq!(
        fx.sql_i64("SELECT COUNT(*) FROM piece_journal WHERE op = 'delete_piece'"),
        1
    );
    for entry in fx.hostile("only").delete_logs() {
        assert!(entry.condition.is_some(), "unconditional delete: {entry:?}");
    }
}

#[tokio::test]
async fn gc_orphan_sweep_respects_layout_age_ownership_and_conditions() {
    let fx = Fixture::new("chunk-hostile-gc-orphans", &[("only", "d1")]);
    let base = fx.fake.clock().now_ms();
    fx.put_new("data/live.bin", content(12, 100)).await;
    let orphan_ref = "11".repeat(32);
    let orphan_head_ref = "22".repeat(32);
    let orphan_manifest =
        format!(".s3drive/chunks/manifests/{orphan_ref}/00000000000000000001.cbor");
    let orphan_head = format!(".s3drive/chunks/heads/{orphan_head_ref}.json");
    fx.control_put(&orphan_manifest, b"orphan manifest bytes");
    fx.control_put(&orphan_head, b"{}");

    let hostile = [
        format!(".s3drive/chunks/manifests/{orphan_ref}/00000000000000000000.cbor"),
        format!(".s3drive/chunks/manifests/{orphan_ref}/00000000000000000001.cbor.bak"),
        ".s3drive/chunks/manifests/not-a-ref/00000000000000000001.cbor".to_owned(),
        format!(".s3drive/chunks/manifests/{orphan_ref}/00000000000000000001.json"),
        ".s3drive/chunks/transactions/orphan.json".to_owned(),
        ".s3drive/chunks/journal/00000000000000000099.json".to_owned(),
        ".s3drive/chunks/snapshots/orphan.json".to_owned(),
        ".s3drive/other/keep.json".to_owned(),
        ".s3drive/chunks/heads/not-a-ref.json".to_owned(),
    ];
    for key in &hostile {
        fx.control_put(key, b"hostile");
    }
    let live_ref = s3drive_manifest::FileRef::of_key("data/live.bin");
    let live_manifest_key = fx.plane.manifest_key(&live_ref, 1);
    let live_head_key = fx.plane.head_key(&live_ref);
    let live_manifest_bytes = fx.control_object(&live_manifest_key).unwrap();
    let live_head_bytes = fx.control_object(&live_head_key).unwrap();

    let (manifests, heads) = gc_orphans(&fx, base + 10_000, 1_000).await.unwrap();
    assert_eq!(manifests, 1, "orphan manifest count");
    assert_eq!(heads, 1, "orphan head count");
    assert!(fx.control_object(&orphan_manifest).is_none());
    assert!(fx.control_object(&orphan_head).is_none());
    for key in &hostile {
        assert!(
            fx.control_object(key).is_some(),
            "hostile key {key} was deleted"
        );
    }
    assert_eq!(
        fx.control_object(&live_manifest_key).unwrap(),
        live_manifest_bytes
    );
    assert_eq!(fx.control_object(&live_head_key).unwrap(), live_head_bytes);

    // young orphan is kept until the grace passes
    let young_ref = "33".repeat(32);
    let young = format!(".s3drive/chunks/manifests/{young_ref}/00000000000000000001.cbor");
    fx.control_put(&young, b"young");
    let now = fx.fake.clock().now_ms();
    assert_eq!(gc_orphans(&fx, now + 999, 1_000).await.unwrap(), (0, 0));
    assert!(fx.control_object(&young).is_some());
    assert_eq!(gc_orphans(&fx, now + 1_000, 1_000).await.unwrap(), (1, 0));
    assert!(fx.control_object(&young).is_none());

    // no Last-Modified: never old enough
    let fx = Fixture::new("chunk-hostile-gc-orphans-notime", &[("only", "d1")]);
    fx.set_head("only", HeadMode::StripLastModified);
    fx.control_put(&orphan_manifest, b"orphan");
    let now = fx.fake.clock().now_ms();
    assert_eq!(gc_orphans(&fx, now + 100_000, 1_000).await.unwrap(), (0, 0));
    assert!(fx.control_object(&orphan_manifest).is_some());

    // no etag: never deleted
    let fx = Fixture::new("chunk-hostile-gc-orphans-noetag", &[("only", "d1")]);
    fx.set_head("only", HeadMode::StripEtag);
    fx.control_put(&orphan_manifest, b"orphan");
    let now = fx.fake.clock().now_ms();
    assert_eq!(gc_orphans(&fx, now + 100_000, 1_000).await.unwrap(), (0, 0));
    assert!(fx.control_object(&orphan_manifest).is_some());

    // changed under the condition (412): skipped, object kept
    let fx = Fixture::new("chunk-hostile-gc-orphans-changed", &[("only", "d1")]);
    fx.control_put(&orphan_manifest, b"orphan");
    fx.set_delete("only", DeleteMode::Changed);
    let now = fx.fake.clock().now_ms();
    assert_eq!(gc_orphans(&fx, now + 100_000, 1_000).await.unwrap(), (0, 0));
    assert!(fx.control_object(&orphan_manifest).is_some());

    // control member does not confirm conditional delete: skipped, no delete call
    let plan = MemberPlan::new("only", "d1").conditional_delete(false);
    let fx = Fixture::with_plans(
        "chunk-hostile-gc-orphans-nocond",
        vec![plan],
        small_policy(),
        CHAIN_KEY,
    );
    fx.control_put(&orphan_manifest, b"orphan");
    let now = fx.fake.clock().now_ms();
    assert_eq!(gc_orphans(&fx, now + 100_000, 1_000).await.unwrap(), (0, 0));
    assert!(fx.control_object(&orphan_manifest).is_some());
    assert_eq!(fx.hostile("only").delete_calls(), 0);
}

#[tokio::test]
async fn gc_tampered_piece_row_aborts_the_sweep_without_deleting() {
    let fx = Fixture::new("chunk-hostile-gc-tampered", &[("only", "d1")]);
    let base = fx.fake.clock().now_ms();
    let dead = seed_dead_file(&fx, "data/dead.bin", 13).await;
    assert_eq!(gc_mark(&fx, base).await.unwrap().candidates, 1);
    fx.sql_exec(&format!(
        "UPDATE chunk_pieces SET physical_key = '.s3drive/chunks/evil' WHERE chunk_id = '{}'",
        dead.chunk_id
    ));
    let err = gc_sweep(&fx, base + 5000, 1000).await.unwrap_err();
    assert!(matches!(err, GcError::Catalog(_)), "{err:?}");
    assert_eq!(fx.hostile("only").delete_calls(), 0);
    assert!(fx.member_object("only", &dead.physical_key).is_some());
    assert!(fx.chunk_row(&dead.chunk_id).is_some());
    assert_eq!(fx.sql_i64("SELECT COUNT(*) FROM chunk_gc_candidates"), 1);
}
