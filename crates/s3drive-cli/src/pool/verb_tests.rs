//! The chunk-model store verbs against a real chunk catalog and a fake member
//! fleet: verify, gc, repair, rebalance, snapshot, import, rebuild-index,
//! analytics, drain/detach and migrate's preconditions.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_core::{ObjectKey, ReadCondition};
use s3drive_metadata::{MetadataDb, NamespaceStore};
// NamespaceMode is used through the managed namespace setup below.
use s3drive_namespace::NamespaceMode;
use s3drive_storage::{DeleteRequest, HeadRequest, ObjectStore};
use tokio_util::sync::CancellationToken;

use super::command::{
    DetachArgs, DrainArgs, GcArgs, ImportArgs, MemberCommand, MigrateArgs, PoolCommand,
    RebalanceArgs, RebuildIndexArgs, RepairArgs, SnapshotCommand, SnapshotCreateArgs,
    SnapshotDeleteArgs, SnapshotListArgs, SnapshotShowArgs, VerifyArgs,
};
use super::fixtures::*;
use super::run_report_with;
use crate::error::CliError;

fn run_world(world: &World, command: PoolCommand) -> Result<super::Report, CliError> {
    run_report_with(&world.context, command, world.adapters.as_ref())
}

fn verify(
    world: &World,
    deep: bool,
    sample: Option<u32>,
    chunk: Option<&str>,
    member: Option<&str>,
) -> Result<super::Report, CliError> {
    run_world(
        world,
        PoolCommand::Verify(VerifyArgs {
            name: "prod".to_owned(),
            deep,
            sample,
            chunk: chunk.map(str::to_owned),
            member: member.map(str::to_owned),
            json: true,
        }),
    )
}

fn catalog_write(world: &World, sql: &str, params: impl rusqlite::Params) {
    let mut guard = world
        .assembly
        .as_ref()
        .expect("assembly open")
        .catalog()
        .lock()
        .unwrap();
    guard
        .write_immediate(|tx| -> Result<(), rusqlite::Error> {
            tx.execute(sql, params)?;
            Ok(())
        })
        .unwrap();
}

fn catalog_value(world: &World, sql: &str) -> String {
    let guard = world
        .assembly
        .as_ref()
        .expect("assembly open")
        .catalog()
        .lock()
        .unwrap();
    guard
        .read_with(|conn| -> Result<String, CliError> {
            conn.query_row(sql, [], |row| {
                Ok(match row.get::<_, rusqlite::types::Value>(0)? {
                    rusqlite::types::Value::Null => String::new(),
                    rusqlite::types::Value::Integer(number) => number.to_string(),
                    rusqlite::types::Value::Real(number) => number.to_string(),
                    rusqlite::types::Value::Text(text) => text,
                    rusqlite::types::Value::Blob(bytes) => {
                        String::from_utf8_lossy(&bytes).into_owned()
                    }
                })
            })
            .map_err(|error| CliError::message(error.to_string()))
        })
        .unwrap()
}

fn object_count(world: &World, member: &str) -> usize {
    world.fake(member).object_count()
}

fn objects_hold(world: &World, member: &str, key: &str) -> bool {
    world.fake(member).object(key).is_some()
}

// ---------------------------------------------------------------------------
// verify
// ---------------------------------------------------------------------------

#[test]
fn verify_is_clean_on_a_fresh_world_and_deep_reads_the_pieces() {
    let world = World::new(
        "verify-clean",
        &chunk_document("single", "4MiB"),
        &[("s3drive/data/a", 1 << 20)],
    );
    let report = verify(&world, false, None, None, None).unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(report.text.contains("\"clean\": true"), "{}", report.text);
    let report = verify(&world, true, None, None, None).unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    let json: serde_json::Value = serde_json::from_str(&report.text).unwrap();
    assert_eq!(json["summary"]["deep_chunks"], 1);
    assert_eq!(json["summary"]["deep_pieces"], 1);
    assert_eq!(json["summary"]["manifests_verified"], 1);
}

#[test]
fn verify_deep_catches_a_corrupted_piece_object() {
    let world = World::new(
        "verify-corrupt",
        &chunk_document("single", "4MiB"),
        &[("s3drive/data/a", 1 << 20)],
    );
    // corrupt the only copy's bytes on whichever member holds it
    let key = catalog_value(&world, "SELECT physical_key FROM chunk_pieces LIMIT 1");
    let member = catalog_value(&world, "SELECT member_id FROM chunk_pieces LIMIT 1");
    let len = world.fake(&member).object(&key).unwrap().len();
    world.fake(&member).put_external(&key, &vec![0u8; len]);
    let report = verify(&world, true, None, None, None).unwrap();
    assert_eq!(report.outcome.code(), 25, "{}", report.text);
    let json: serde_json::Value = serde_json::from_str(&report.text).unwrap();
    assert!(
        json["findings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|finding| finding["kind"] == "deep"),
        "{}",
        report.text
    );
    // the local (non-deep) pass still trusts the catalog row states
    let report = verify(&world, false, None, None, None).unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
}

#[test]
fn verify_catches_a_ledger_drift_and_piece_state() {
    let world = World::new(
        "verify-ledger",
        &chunk_document("single", "4MiB"),
        &[("s3drive/data/a", 1 << 20)],
    );
    let member = catalog_value(&world, "SELECT member_id FROM chunk_pieces LIMIT 1");
    catalog_write(
        &world,
        "UPDATE capacity SET indexed_used = indexed_used + 1 WHERE member_id = ?1",
        rusqlite::params![member],
    );
    let report = verify(&world, false, None, None, None).unwrap();
    assert_eq!(report.outcome.code(), 25, "{}", report.text);
    assert!(
        report.text.contains("\"kind\": \"ledger\""),
        "{}",
        report.text
    );
    catalog_write(
        &world,
        "UPDATE capacity SET indexed_used = indexed_used - 1 WHERE member_id = ?1",
        rusqlite::params![member],
    );
    catalog_write(
        &world,
        "UPDATE chunk_pieces SET state = 'stale' WHERE member_id = ?1",
        rusqlite::params![member],
    );
    let report = verify(&world, false, None, None, None).unwrap();
    assert_eq!(report.outcome.code(), 25, "{}", report.text);
    assert!(
        report.text.contains("\"kind\": \"pieces\""),
        "{}",
        report.text
    );
}

#[test]
fn verify_sample_and_chunk_filters_narrow_the_deep_pass() {
    let world = World::new(
        "verify-sample",
        &chunk_document("single", "4MiB"),
        &[("s3drive/data/a", 2 << 20)],
    );
    let report = verify(&world, true, Some(1), None, None).unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    let json: serde_json::Value = serde_json::from_str(&report.text).unwrap();
    assert_eq!(json["summary"]["deep_chunks"], 1);
    let chunk = catalog_value(&world, "SELECT id FROM chunks LIMIT 1");
    let report = verify(&world, true, None, Some(&chunk), None).unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(report.text.contains(&chunk), "{}", report.text);
    // unknown member is refused before any read
    let error = verify(&world, false, None, None, Some("nobody")).unwrap_err();
    assert!(error.to_string().contains("not in this pool"), "{error}");
}

// ---------------------------------------------------------------------------
// gc
// ---------------------------------------------------------------------------

fn delete_managed(world: &World, key: &str) {
    let runtime = World::runtime();
    let request_key = ObjectKey::new(key).unwrap();
    let head = runtime
        .block_on(world.store().head(
            HeadRequest::new(request_key.clone()),
            CancellationToken::new(),
        ))
        .unwrap();
    let etag = head.revision.etag.unwrap();
    runtime
        .block_on(world.store().delete(
            DeleteRequest {
                key: request_key,
                condition: ReadCondition::new(Some(etag), None),
            },
            CancellationToken::new(),
        ))
        .unwrap();
}

#[test]
fn gc_dry_run_writes_nothing_and_a_real_sweep_collects_the_dead_chunk() {
    let world = World::new("gc-sweep", &chunk_document("single", "4MiB"), &[]);
    let physical;
    // an orphaned chunk: a chunk row and its piece object that no file or
    // snapshot references (the shape an aborted upload leaves behind)
    {
        use s3drive_catalog::pool::model::{
            Checksum as CatalogChecksum, ChunkEncoding, PieceRole, PieceState,
        };
        use s3drive_catalog::pool::{
            ChunkId as CatalogChunkId, NewChunk, NewPiece, chunk_insert, piece_upsert,
        };
        use sha2::{Digest as _, Sha256};
        let bytes = vec![9u8; 1024];
        let digest = Sha256::digest(&bytes).to_vec();
        let core =
            s3drive_core::Checksum::from_digest(s3drive_core::ChecksumAlgorithm::Sha256, &digest)
                .unwrap();
        let checksum = CatalogChecksum::from_core(&core);
        let id = "ab".repeat(32);
        let key = format!("s3drive/chunks/r/{}/{}", &id[..2], id);
        let etag = world.fake("aws").put_external(&key, &bytes);
        let key_for_store = key.clone();
        let spec = world
            .assembly
            .as_ref()
            .unwrap()
            .pool()
            .members
            .iter()
            .find(|spec| spec.id.as_str() == "aws")
            .cloned()
            .unwrap();
        let key_digest = s3drive_pool::piece_key_digest(&spec.prefix, "prod", &id, None);
        let fingerprint = s3drive_chunk::member_endpoint_fingerprint(&spec);
        let mut guard = world.assembly.as_ref().unwrap().catalog().lock().unwrap();
        guard
            .write_immediate(|tx| -> Result<(), super::store::TxError> {
                const NOW: u64 = 1_000;
                let chunk_id = CatalogChunkId::parse(&id)
                    .map_err(|error| super::store::TxError::Detail(error.to_string()))?;
                chunk_insert(
                    tx,
                    NewChunk::new(
                        chunk_id.clone(),
                        bytes.len() as u64,
                        checksum.clone(),
                        ChunkEncoding::Raw,
                        1,
                        digest.clone(),
                        NOW,
                    )
                    .with_ready(true),
                )
                .map_err(|error| super::store::TxError::Detail(error.to_string()))?;
                piece_upsert(
                    tx,
                    NewPiece {
                        chunk_id,
                        piece_index: 0,
                        role: PieceRole::Primary,
                        member_id: "aws".to_owned(),
                        physical_key: key_for_store,
                        key_digest,
                        endpoint_fingerprint: fingerprint,
                        checksum,
                        member_etag: Some(etag),
                        member_size: Some(bytes.len() as u64),
                        state: PieceState::Present,
                        verified_at_ms: Some(NOW),
                        written_at_ms: NOW,
                    },
                )
                .map_err(|error| super::store::TxError::Detail(error.to_string()))?;
                Ok(())
            })
            .unwrap();
        physical = key;
    }
    let before = catalog_value(&world, "SELECT COUNT(*) FROM chunk_gc_candidates");
    assert_eq!(before, "0");
    let dry = run_world(
        &world,
        PoolCommand::Gc(GcArgs {
            name: "prod".to_owned(),
            dry_run: true,
            grace: Some(0),
            max_bytes: None,
            json: true,
        }),
    )
    .unwrap();
    assert_eq!(dry.outcome.code(), 0, "{}", dry.text);
    let json: serde_json::Value = serde_json::from_str(&dry.text).unwrap();
    assert_eq!(json["candidates"], 1, "{}", dry.text);
    assert_eq!(
        catalog_value(&world, "SELECT COUNT(*) FROM chunk_gc_candidates"),
        "0",
        "dry run must not mark candidates"
    );
    assert!(
        objects_hold(&world, "aws", &physical),
        "sanity: the piece object exists"
    );
    let swept = run_world(
        &world,
        PoolCommand::Gc(GcArgs {
            name: "prod".to_owned(),
            dry_run: false,
            grace: Some(0),
            max_bytes: None,
            json: true,
        }),
    )
    .unwrap();
    assert_eq!(swept.outcome.code(), 0, "{}", swept.text);
    let json: serde_json::Value = serde_json::from_str(&swept.text).unwrap();
    assert_eq!(json["candidates"], 1, "{}", swept.text);
    assert_eq!(json["swept_chunks"], 1, "{}", swept.text);
    assert_eq!(json["swept_pieces"], 1, "{}", swept.text);
    assert_eq!(json["deferred"], 0, "{}", swept.text);
    assert!(
        !objects_hold(&world, "aws", &physical),
        "the dead piece object is gone"
    );
    assert_eq!(
        catalog_value(&world, "SELECT COUNT(*) FROM chunks"),
        "0",
        "the unreachable chunk row is gone"
    );
    // second run is a no-op
    let again = run_world(
        &world,
        PoolCommand::Gc(GcArgs {
            name: "prod".to_owned(),
            dry_run: false,
            grace: Some(0),
            max_bytes: None,
            json: true,
        }),
    )
    .unwrap();
    let json: serde_json::Value = serde_json::from_str(&again.text).unwrap();
    assert_eq!(json["swept_chunks"], 0, "{}", again.text);
}

#[test]
fn gc_sweeps_a_tombstoned_files_chunk_and_verify_stays_clean() {
    let world = World::new(
        "gc-tombstone",
        &chunk_document("single", "4MiB"),
        &[("s3drive/data/a", 1 << 20)],
    );
    assert_eq!(
        verify(&world, false, None, None, None)
            .unwrap()
            .outcome
            .code(),
        0,
        "sanity: the world starts clean"
    );
    delete_managed(&world, "s3drive/data/a");

    let swept = run_world(
        &world,
        PoolCommand::Gc(GcArgs {
            name: "prod".to_owned(),
            dry_run: false,
            grace: Some(0),
            max_bytes: None,
            json: true,
        }),
    )
    .unwrap();
    assert_eq!(swept.outcome.code(), 0, "{}", swept.text);
    let json: serde_json::Value = serde_json::from_str(&swept.text).unwrap();
    assert_eq!(json["candidates"], 1, "{}", swept.text);
    assert_eq!(json["swept_chunks"], 1, "{}", swept.text);
    assert_eq!(json["swept_pieces"], 1, "{}", swept.text);
    assert_eq!(json["deferred"], 0, "{}", swept.text);
    assert_eq!(
        json["snapshot_written"], true,
        "the post-GC catalog snapshot body validates: {}",
        swept.text
    );
    assert_eq!(
        catalog_value(&world, "SELECT COUNT(*) FROM chunks"),
        "0",
        "the tombstones dead chunk is gone"
    );
    assert_eq!(
        catalog_value(&world, "SELECT COUNT(*) FROM chunk_refs"),
        "0",
        "its dead refs are pruned"
    );
    assert_eq!(
        catalog_value(
            &world,
            "SELECT state || ':' || generation FROM chunk_files WHERE file_key = 's3drive/data/a'"
        ),
        "deleted:2",
        "the tombstone row survives"
    );
    assert_eq!(
        catalog_value(&world, "SELECT COUNT(*) FROM chunk_generations"),
        "1",
        "the generation row survives for history and snapshots"
    );

    let again = run_world(
        &world,
        PoolCommand::Gc(GcArgs {
            name: "prod".to_owned(),
            dry_run: false,
            grace: Some(0),
            max_bytes: None,
            json: true,
        }),
    )
    .unwrap();
    assert_eq!(again.outcome.code(), 0, "{}", again.text);
    let json: serde_json::Value = serde_json::from_str(&again.text).unwrap();
    assert_eq!(json["swept_chunks"], 0, "{}", again.text);

    let after = verify(&world, false, None, None, None).unwrap();
    assert_eq!(after.outcome.code(), 0, "{}", after.text);
    assert!(after.text.contains("\"clean\": true"), "{}", after.text);
}

#[test]
fn gc_refuses_with_exit_26_while_the_pool_lock_is_held() {
    let world = World::new(
        "gc-locked",
        &chunk_document("single", "4MiB"),
        &[("s3drive/data/a", 1 << 20)],
    );
    let runtime = World::runtime();
    let taken = runtime
        .block_on(crate::exclusive::take_at(
            "mount prod",
            "",
            world.assembly.as_ref().unwrap().control_store(),
        ))
        .unwrap()
        .unwrap();
    let error = run_world(
        &world,
        PoolCommand::Gc(GcArgs {
            name: "prod".to_owned(),
            dry_run: false,
            grace: Some(0),
            max_bytes: None,
            json: false,
        }),
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 26, "{error}");
    assert!(error.to_string().contains("locked"), "{error}");
    runtime.block_on(taken.lock.release()).unwrap();
}

// ---------------------------------------------------------------------------
// rebalance
// ---------------------------------------------------------------------------

#[test]
fn rebalance_dry_run_prints_a_plan_and_moves_nothing() {
    let world = World::new(
        "rebalance",
        &chunk_document("single", "4MiB"),
        &[("s3drive/data/a", 1 << 20)],
    );
    let objects_before = object_count(&world, "aws") + object_count(&world, "r2");
    let report = run_world(
        &world,
        PoolCommand::Rebalance(RebalanceArgs {
            name: "prod".to_owned(),
            dry_run: true,
            resume: false,
            max_bytes: Some(1 << 30),
            max_moves: Some(4),
            max_bandwidth: Some(50 * 1024 * 1024),
            max_concurrency: Some(2),
        }),
    )
    .unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(
        report.text.contains("dry run:    nothing was moved"),
        "{}",
        report.text
    );
    assert_eq!(
        object_count(&world, "aws") + object_count(&world, "r2"),
        objects_before
    );
}

#[test]
fn rebalance_resume_refuses_with_26_while_a_mount_holds_the_lock() {
    let world = World::new(
        "rebalance-lock",
        &chunk_document("single", "4MiB"),
        &[("s3drive/data/a", 1 << 20)],
    );
    let runtime = World::runtime();
    let taken = runtime
        .block_on(crate::exclusive::take_at(
            "mount prod",
            "",
            world.assembly.as_ref().unwrap().control_store(),
        ))
        .unwrap()
        .unwrap();
    let error = run_world(
        &world,
        PoolCommand::Rebalance(RebalanceArgs {
            name: "prod".to_owned(),
            dry_run: false,
            resume: true,
            max_bytes: None,
            max_moves: None,
            max_bandwidth: None,
            max_concurrency: None,
        }),
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 26, "{error}");
    runtime.block_on(taken.lock.release()).unwrap();
}

// ---------------------------------------------------------------------------
// repair
// ---------------------------------------------------------------------------

#[test]
fn repair_rebuilds_a_lost_mirror_copy_and_reports_clean_afterwards() {
    let world = World::new(
        "repair-mirror",
        &chunk_document("mirror-2", "4MiB"),
        &[("s3drive/data/a", 1 << 20)],
    );
    let key = catalog_value(&world, "SELECT physical_key FROM chunk_pieces LIMIT 1");
    // lose one copy on the member that holds it
    let lost_member = catalog_value(
        &world,
        &format!(
            "SELECT member_id FROM chunk_pieces WHERE physical_key = '{key}' ORDER BY member_id LIMIT 1"
        ),
    );
    let etag = world.fake(&lost_member).object_etag(&key).unwrap();
    let request = DeleteRequest {
        key: ObjectKey::new(&key).unwrap(),
        condition: ReadCondition::new(Some(s3drive_core::Etag::new(etag).unwrap()), None),
    };
    World::runtime()
        .block_on(
            world
                .fake(&lost_member)
                .delete(request, CancellationToken::new()),
        )
        .unwrap();
    catalog_write(
        &world,
        "UPDATE chunk_pieces SET state = 'missing', member_etag = NULL WHERE physical_key = ?1 AND member_id = ?2",
        rusqlite::params![key, lost_member],
    );
    let dry = run_world(
        &world,
        PoolCommand::Repair(RepairArgs {
            name: "prod".to_owned(),
            dry_run: true,
            chunk: None,
            max_bytes: None,
            max_moves: None,
            max_bandwidth: None,
            max_concurrency: None,
            json: true,
        }),
    )
    .unwrap();
    assert_eq!(dry.outcome.code(), 0, "{}", dry.text);
    let json: serde_json::Value = serde_json::from_str(&dry.text).unwrap();
    assert_eq!(json["tasks"], 1, "{}", dry.text);
    assert_eq!(json["repaired"], 0, "{}", dry.text);
    let report = run_world(
        &world,
        PoolCommand::Repair(RepairArgs {
            name: "prod".to_owned(),
            dry_run: false,
            chunk: None,
            max_bytes: None,
            max_moves: None,
            max_bandwidth: None,
            max_concurrency: None,
            json: true,
        }),
    )
    .unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    let json: serde_json::Value = serde_json::from_str(&report.text).unwrap();
    assert_eq!(json["repaired"], 1, "{}", report.text);
    assert_eq!(
        catalog_value(
            &world,
            "SELECT COUNT(*) FROM chunk_pieces WHERE state = 'present'"
        ),
        "2",
        "both mirror copies are present again"
    );
    let verify_report = verify(&world, true, None, None, None).unwrap();
    assert_eq!(verify_report.outcome.code(), 0, "{}", verify_report.text);
}

fn six_member_document(protection: &str) -> String {
    let mut text = String::from(
        "# six failure domains\n[global]\nlog_level = \"info\"\n\n[pool]\nname = \"prod\"\n\
         drive_letter = \"S:\"\nconsistency = \"exclusive\"\ncapacity = { mode = \"quota\" }\n\n",
    );
    text.push_str(&format!(
        "[pool.chunks]\nprotection = \"{protection}\"\nchunk_size = \"4MiB\"\ndedup = \"off\"\n\n\
         [pool.metadata]\nmember = \"m1\"\n\n"
    ));
    for index in 1..=6 {
        let id = format!("m{index}");
        text.push_str(&format!(
            "[[pool.members]]\nid = \"{id}\"\nprovider = \"s3\"\nendpoint = \"https://{id}.example.com\"\n\
             bucket = \"{id}-bucket\"\nfailure_domain = \"named:{id}\"\ncapacity_limit = \"100GiB\"\n\
             use_installer_credentials = false\n\n[pool.members.capabilities]\n\
             conditional_writes = \"confirmed\"\n\n"
        ));
    }
    text
}

#[test]
fn repair_reconstructs_a_missing_ec_shard_and_flags_an_unrecoverable_chunk() {
    let world = World::new(
        "repair-ec",
        &six_member_document("ec-4-2"),
        &[("s3drive/data/a", 1 << 20)],
    );
    let shard_key = catalog_value(
        &world,
        "SELECT physical_key FROM chunk_pieces WHERE piece_index = 2 LIMIT 1",
    );
    let shard_member = catalog_value(
        &world,
        &format!("SELECT member_id FROM chunk_pieces WHERE physical_key = '{shard_key}' LIMIT 1"),
    );
    let etag = world.fake(&shard_member).object_etag(&shard_key).unwrap();
    let request = DeleteRequest {
        key: ObjectKey::new(&shard_key).unwrap(),
        condition: ReadCondition::new(Some(s3drive_core::Etag::new(etag).unwrap()), None),
    };
    World::runtime()
        .block_on(
            world
                .fake(&shard_member)
                .delete(request, CancellationToken::new()),
        )
        .unwrap();
    catalog_write(
        &world,
        "UPDATE chunk_pieces SET state = 'missing', member_etag = NULL WHERE physical_key = ?1",
        rusqlite::params![shard_key],
    );
    let report = run_world(
        &world,
        PoolCommand::Repair(RepairArgs {
            name: "prod".to_owned(),
            dry_run: false,
            chunk: None,
            max_bytes: None,
            max_moves: None,
            max_bandwidth: None,
            max_concurrency: None,
            json: true,
        }),
    )
    .unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    let json: serde_json::Value = serde_json::from_str(&report.text).unwrap();
    assert_eq!(json["repaired"], 1, "{}", report.text);
    let verify_report = verify(&world, true, None, None, None).unwrap();
    assert_eq!(verify_report.outcome.code(), 0, "{}", verify_report.text);
    // now lose three shards: below the EC read quorum
    let victims: Vec<String> = {
        let guard = world.assembly.as_ref().unwrap().catalog().lock().unwrap();
        guard
            .read_with(|conn| {
                let mut statement = conn
                    .prepare("SELECT chunk_id || ':' || piece_index FROM chunk_pieces LIMIT 3")
                    .unwrap();
                let rows = statement
                    .query_map([], |row| row.get::<_, String>(0))
                    .map_err(|error| CliError::message(error.to_string()))?
                    .map(|row| row.map_err(|error| CliError::message(error.to_string())))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok::<Vec<String>, CliError>(rows)
            })
            .unwrap()
    };
    for victim in &victims {
        let (chunk, index) = victim.split_once(':').unwrap();
        catalog_write(
            &world,
            "UPDATE chunk_pieces SET state = 'missing' WHERE chunk_id = ?1 AND piece_index = ?2",
            rusqlite::params![chunk, index.parse::<i64>().unwrap()],
        );
    }
    let report = run_world(
        &world,
        PoolCommand::Repair(RepairArgs {
            name: "prod".to_owned(),
            dry_run: false,
            chunk: None,
            max_bytes: None,
            max_moves: None,
            max_bandwidth: None,
            max_concurrency: None,
            json: true,
        }),
    )
    .unwrap();
    assert_eq!(report.outcome.code(), 25, "{}", report.text);
    let json: serde_json::Value = serde_json::from_str(&report.text).unwrap();
    assert!(
        !json["unrecoverable"].as_array().unwrap().is_empty(),
        "{}",
        report.text
    );
}

// ---------------------------------------------------------------------------
// snapshot
// ---------------------------------------------------------------------------

fn snapshot_command(command: SnapshotCommand) -> PoolCommand {
    PoolCommand::Snapshot(command)
}

#[test]
fn snapshot_create_list_show_delete_round_trips_refs() {
    let world = World::new(
        "snapshot",
        &chunk_document("single", "4MiB"),
        &[("s3drive/data/a", 1 << 20)],
    );
    let created = run_world(
        &world,
        snapshot_command(SnapshotCommand::Create(SnapshotCreateArgs {
            pool: "prod".to_owned(),
            name: Some("pin-one".to_owned()),
            file: vec![],
        })),
    )
    .unwrap();
    assert_eq!(created.outcome.code(), 0, "{}", created.text);
    assert!(
        created.text.contains("pinned 1 generation(s)"),
        "{}",
        created.text
    );
    let listed = run_world(
        &world,
        snapshot_command(SnapshotCommand::List(SnapshotListArgs {
            pool: "prod".to_owned(),
            json: true,
        })),
    )
    .unwrap();
    let json: serde_json::Value = serde_json::from_str(&listed.text).unwrap();
    let snapshots = json.as_array().unwrap();
    assert_eq!(snapshots.len(), 1, "{}", listed.text);
    assert_eq!(snapshots[0]["name"], "pin-one");
    assert_eq!(snapshots[0]["state"], "active");
    assert_eq!(snapshots[0]["refs"], 1);
    let shown = run_world(
        &world,
        snapshot_command(SnapshotCommand::Show(SnapshotShowArgs {
            pool: "prod".to_owned(),
            id: "pin-one".to_owned(),
            json: true,
        })),
    )
    .unwrap();
    let json: serde_json::Value = serde_json::from_str(&shown.text).unwrap();
    assert_eq!(json["refs"][0]["file_key"], "s3drive/data/a");
    assert_eq!(json["refs"][0]["generation"], 1);
    // an unknown snapshot is a plain refusal (exit 1)
    let error = run_world(
        &world,
        snapshot_command(SnapshotCommand::Show(SnapshotShowArgs {
            pool: "prod".to_owned(),
            id: "nope".to_owned(),
            json: false,
        })),
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 1, "{error}");
    let deleted = run_world(
        &world,
        snapshot_command(SnapshotCommand::Delete(SnapshotDeleteArgs {
            pool: "prod".to_owned(),
            id: "pin-one".to_owned(),
        })),
    )
    .unwrap();
    assert_eq!(deleted.outcome.code(), 0, "{}", deleted.text);
    let listed = run_world(
        &world,
        snapshot_command(SnapshotCommand::List(SnapshotListArgs {
            pool: "prod".to_owned(),
            json: true,
        })),
    )
    .unwrap();
    let json: serde_json::Value = serde_json::from_str(&listed.text).unwrap();
    assert_eq!(json.as_array().unwrap().len(), 0, "{}", listed.text);
    let error = run_world(
        &world,
        snapshot_command(SnapshotCommand::Delete(SnapshotDeleteArgs {
            pool: "prod".to_owned(),
            id: "pin-one".to_owned(),
        })),
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 1, "{error}");
}

#[test]
fn snapshot_create_refuses_a_live_generation_whose_refs_are_gone() {
    let world = World::new(
        "snapshot-pruned",
        &chunk_document("single", "4MiB"),
        &[("s3drive/data/a", 1 << 20)],
    );
    // a catalog whose current generation lost its refs: pinning it would make
    // a later strict restore/verify fail on an active snapshot
    catalog_write(
        &world,
        "DELETE FROM chunk_refs WHERE file_key = 's3drive/data/a' AND generation = 1",
        [],
    );
    let before = world.fake(world.control_member()).object_count();
    for (name, file) in [
        ("pin-bad-all", Vec::new()),
        ("pin-bad-one", vec!["s3drive/data/a".to_owned()]),
    ] {
        let error = run_world(
            &world,
            snapshot_command(SnapshotCommand::Create(SnapshotCreateArgs {
                pool: "prod".to_owned(),
                name: Some(name.to_owned()),
                file,
            })),
        )
        .unwrap_err();
        assert_eq!(error.exit_code(), 26, "{error}");
        assert!(error.to_string().contains("cannot be pinned"), "{error}");
    }
    assert_eq!(
        catalog_value(&world, "SELECT COUNT(*) FROM chunk_snapshots"),
        "0"
    );
    assert_eq!(
        catalog_value(&world, "SELECT COUNT(*) FROM chunk_snapshot_refs"),
        "0"
    );
    assert_eq!(
        world.fake(world.control_member()).object_count(),
        before,
        "a refused pin must not leave an orphan control record"
    );
}

// ---------------------------------------------------------------------------
// import
// ---------------------------------------------------------------------------

fn import_document() -> String {
    pool_document().replace(
        "id = \"r2\"\nprovider = \"r2\"\nendpoint = \"https://r2.example.com\"\nbucket = \"r2-bucket\"",
        "id = \"r2\"\nprovider = \"r2\"\nendpoint = \"https://r2.example.com\"\nbucket = \"r2-bucket\"\nprefix = \"raw/\"\nmode = \"import\"",
    )
}

#[test]
fn import_ingests_foreign_objects_and_only_removes_the_source_after_commit() {
    let world = World::new("import", &import_document(), &[]);
    world
        .fake("r2")
        .put_external("raw/photo.bin", b"foreign bytes");
    // keys are relative to the member's configured prefix (`raw/`): both the
    // foreign object and the member's reserved control key sit under it
    world
        .fake("r2")
        .put_external("raw/.s3drive/keep.json", b"control");
    // objects outside the member's subtree are not listed, never ingested and
    // never removed
    world.fake("r2").put_external("outside.bin", b"not ours");
    let dry = run_world(
        &world,
        PoolCommand::Import(ImportArgs {
            pool: "prod".to_owned(),
            member: "r2".to_owned(),
            prefix: None,
            remove_source: false,
            dry_run: true,
            json: true,
        }),
    )
    .unwrap();
    assert_eq!(dry.outcome.code(), 0, "{}", dry.text);
    let json: serde_json::Value = serde_json::from_str(&dry.text).unwrap();
    assert_eq!(json["ingested"], 1, "{}", dry.text);
    assert_eq!(json["skipped_reserved"], 1, "{}", dry.text);
    assert!(
        objects_hold(&world, "r2", "raw/photo.bin"),
        "sanity: the source exists"
    );
    // nothing was written by the dry run
    assert_eq!(
        catalog_value(
            &world,
            "SELECT COUNT(*) FROM chunk_files WHERE file_key LIKE 'foreign/%'"
        ),
        "0",
        "dry run must not commit chunk files"
    );
    let report = run_world(
        &world,
        PoolCommand::Import(ImportArgs {
            pool: "prod".to_owned(),
            member: "r2".to_owned(),
            prefix: None,
            remove_source: false,
            dry_run: false,
            json: true,
        }),
    )
    .unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    let json: serde_json::Value = serde_json::from_str(&report.text).unwrap();
    assert_eq!(json["listed"], 2, "{}", report.text);
    assert_eq!(json["ingested"], 1, "{}", report.text);
    assert_eq!(json["skipped_reserved"], 1, "{}", report.text);
    assert!(
        objects_hold(&world, "r2", "outside.bin"),
        "a key outside the member's prefix is out of import's reach"
    );
    assert_eq!(
        catalog_value(
            &world,
            "SELECT COUNT(*) FROM chunk_files WHERE file_key = 'foreign/r2/photo.bin'"
        ),
        "1"
    );
    assert_eq!(world.read("foreign/r2/photo.bin"), b"foreign bytes");
    assert!(
        objects_hold(&world, "r2", "raw/photo.bin"),
        "source kept by default"
    );
    // a second run skips the existing file
    let again = run_world(
        &world,
        PoolCommand::Import(ImportArgs {
            pool: "prod".to_owned(),
            member: "r2".to_owned(),
            prefix: None,
            remove_source: true,
            dry_run: false,
            json: true,
        }),
    )
    .unwrap();
    let json: serde_json::Value = serde_json::from_str(&again.text).unwrap();
    assert_eq!(json["skipped_existing"], 1, "{}", again.text);
    assert_eq!(json["ingested"], 0, "{}", again.text);
    // a fresh key removed with --remove-source disappears after the commit
    world.fake("r2").put_external("raw/second.bin", b"second");
    let removed = run_world(
        &world,
        PoolCommand::Import(ImportArgs {
            pool: "prod".to_owned(),
            member: "r2".to_owned(),
            prefix: Some("second".to_owned()),
            remove_source: true,
            dry_run: false,
            json: true,
        }),
    )
    .unwrap();
    assert_eq!(removed.outcome.code(), 0, "{}", removed.text);
    let json: serde_json::Value = serde_json::from_str(&removed.text).unwrap();
    assert_eq!(json["ingested"], 1, "{}", removed.text);
    assert_eq!(json["sources_removed"], 1, "{}", removed.text);
    assert!(!objects_hold(&world, "r2", "raw/second.bin"));
    assert_eq!(world.read("foreign/r2/second.bin"), b"second");
}

#[test]
#[should_panic(expected = "disjoint")]
fn import_refuses_a_document_with_overlapping_member_prefixes() {
    let overlapping = r#"
[pool]
name = "prod"
drive_letter = "S:"
consistency = "exclusive"
capacity = { mode = "quota" }

[pool.metadata]
member = "aws"

[[pool.members]]
id = "aws"
provider = "s3"
endpoint = "https://shared.example.com"
bucket = "shared-bucket"
prefix = "data/"
capacity_limit = "100GiB"
use_installer_credentials = false

[pool.members.capabilities]
conditional_writes = "confirmed"

[[pool.members]]
id = "r2"
provider = "r2"
endpoint = "https://shared.example.com"
bucket = "shared-bucket"
prefix = "data/aws/"
capacity_limit = "100GiB"
mode = "import"
use_installer_credentials = false

[pool.members.capabilities]
conditional_writes = "confirmed"
"#;
    let _ = World::new("import-overlap", overlapping, &[]);
}

#[test]
fn import_refuses_a_member_that_is_not_in_import_mode() {
    let world = World::new("import-mode", &chunk_document("single", "4MiB"), &[]);
    let error = run_world(
        &world,
        PoolCommand::Import(ImportArgs {
            pool: "prod".to_owned(),
            member: "r2".to_owned(),
            prefix: None,
            remove_source: false,
            dry_run: true,
            json: false,
        }),
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 26, "{error}");
    assert!(error.to_string().contains("import mode"), "{error}");
}

// ---------------------------------------------------------------------------
// rebuild-index
// ---------------------------------------------------------------------------

#[test]
fn rebuild_index_adopts_foreign_chunk_files_and_refreshes_revisions() {
    let world = World::new(
        "rebuild",
        &chunk_document("single", "4MiB"),
        &[("foreign/r2/raw/photo.bin", 1024)],
    );
    let report = run_world(
        &world,
        PoolCommand::RebuildIndex(RebuildIndexArgs {
            name: "prod".to_owned(),
        }),
    )
    .unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(
        report.text.contains("adopted:   1 foreign file(s)"),
        "{}",
        report.text
    );
    let managed = crate::engine::pool::pool_namespace().unwrap();
    let index_path = world
        .context
        .data_dir
        .join("mounts")
        .join("prod")
        .join("index.db");
    let index = MetadataDb::open(
        &index_path,
        NamespaceMode::Managed(managed),
        std::time::SystemTime::now(),
    )
    .unwrap();
    let entry = index
        .resolve_path(
            &s3drive_namespace::LogicalPath::from_segments(vec![
                "raw".to_owned(),
                "photo.bin".to_owned(),
            ])
            .unwrap(),
        )
        .unwrap();
    let revision = entry.revision.etag.unwrap();
    assert!(revision.starts_with("c1-"), "revision {revision}");
    assert_eq!(entry.size, 1024);
    assert_eq!(entry.object_key, "foreign/r2/raw/photo.bin");
}

// ---------------------------------------------------------------------------
// drain / detach
// ---------------------------------------------------------------------------

#[test]
fn drain_moves_the_pieces_off_a_member_and_detach_refuses_until_it_is_empty() {
    let world = World::new(
        "drain",
        &chunk_document("single", "4MiB"),
        &[("s3drive/data/a", 1 << 20)],
    );
    let holder = catalog_value(&world, "SELECT member_id FROM chunk_pieces LIMIT 1");
    let other = if holder == "aws" { "r2" } else { "aws" };
    let refused = run_world(
        &world,
        PoolCommand::Member(MemberCommand::Detach(DetachArgs {
            pool: "prod".to_owned(),
            id: holder.clone(),
        })),
    )
    .unwrap_err();
    assert_eq!(refused.exit_code(), 23, "{refused}");
    let drained = run_world(
        &world,
        PoolCommand::Member(MemberCommand::Drain(DrainArgs {
            pool: "prod".to_owned(),
            id: holder.clone(),
            max_bytes: None,
            max_moves: None,
            max_bandwidth: None,
            max_concurrency: None,
            dry_run: false,
        })),
    )
    .unwrap();
    assert_eq!(drained.outcome.code(), 0, "{}", drained.text);
    assert!(
        drained.text.contains("moved:     1 piece(s)"),
        "{}",
        drained.text
    );
    assert!(
        drained.text.contains("remaining: 0 piece(s)"),
        "{}",
        drained.text
    );
    assert_eq!(
        catalog_value(
            &world,
            &format!("SELECT COUNT(*) FROM chunk_pieces WHERE member_id = '{holder}'")
        ),
        "0"
    );
    assert_eq!(
        catalog_value(
            &world,
            &format!("SELECT COUNT(*) FROM chunk_pieces WHERE member_id = '{other}'")
        ),
        "1"
    );
    let detached = run_world(
        &world,
        PoolCommand::Member(MemberCommand::Detach(DetachArgs {
            pool: "prod".to_owned(),
            id: holder.clone(),
        })),
    )
    .unwrap();
    assert_eq!(detached.outcome.code(), 0, "{}", detached.text);
    assert_eq!(
        catalog_value(
            &world,
            &format!("SELECT lifecycle FROM members WHERE id = '{holder}'")
        ),
        "detached"
    );
    let verify_report = verify(&world, true, None, None, None).unwrap();
    assert_eq!(verify_report.outcome.code(), 0, "{}", verify_report.text);
}

#[test]
fn drain_dry_run_changes_nothing() {
    let world = World::new(
        "drain-dry",
        &chunk_document("single", "4MiB"),
        &[("s3drive/data/a", 1 << 20)],
    );
    let holder = catalog_value(&world, "SELECT member_id FROM chunk_pieces LIMIT 1");
    let report = run_world(
        &world,
        PoolCommand::Member(MemberCommand::Drain(DrainArgs {
            pool: "prod".to_owned(),
            id: holder.clone(),
            max_bytes: None,
            max_moves: None,
            max_bandwidth: None,
            max_concurrency: None,
            dry_run: true,
        })),
    )
    .unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(
        report.text.contains("planned:   1 move(s)"),
        "{}",
        report.text
    );
    assert_eq!(
        catalog_value(
            &world,
            &format!("SELECT lifecycle FROM members WHERE id = '{holder}'")
        ),
        "attached",
        "a dry run does not move the lifecycle"
    );
    assert_eq!(
        catalog_value(
            &world,
            &format!("SELECT COUNT(*) FROM chunk_pieces WHERE member_id = '{holder}'")
        ),
        "1"
    );
}

// ---------------------------------------------------------------------------
// analytics
// ---------------------------------------------------------------------------

#[test]
fn analytics_reports_chunk_numbers_and_day_traffic_as_json() {
    let world = World::new(
        "analytics",
        &chunk_document("mirror-2", "4MiB"),
        &[("s3drive/data/a", 2 << 20), ("s3drive/data/b", 1 << 20)],
    );
    let report = run_world(
        &world,
        PoolCommand::Analytics {
            name: Some("prod".to_owned()),
            days: 7,
            json: true,
        },
    )
    .unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    let json: serde_json::Value = serde_json::from_str(&report.text).unwrap();
    assert_eq!(json["schema"], 1);
    assert_eq!(json["view"]["logical"], 3 << 20);
    assert_eq!(json["view"]["files"], 2);
    assert_eq!(json["view"]["chunks"], 2);
    assert_eq!(json["view"]["pieces"], 4);
    assert_eq!(json["view"]["physical"], 6 << 20);
    assert!(
        json["today"]["members"].as_array().unwrap().len() == 2,
        "{}",
        report.text
    );
    assert!(
        json["today"]["cost"].is_object(),
        "cost modelled from the document: {}",
        report.text
    );
    let text = run_world(
        &world,
        PoolCommand::Analytics {
            name: None,
            days: 7,
            json: false,
        },
    )
    .unwrap();
    assert!(
        text.text.contains("usage:     logical 3.0 MiB"),
        "{}",
        text.text
    );
    assert!(text.text.contains("today "), "{}", text.text);
}

// ---------------------------------------------------------------------------
// migrate
// ---------------------------------------------------------------------------

#[test]
fn migrate_refuses_missing_control_credentials_with_exit_26() {
    let fixture = Fixture::new("migrate-precondition");
    let document = chunk_document("single", "4MiB");
    let context = fixture.document(&document);
    let adapters = adapters_without_secret(&document);
    let report = run_report_with(
        &context,
        PoolCommand::Migrate(MigrateArgs {
            name: "prod".to_owned(),
            dry_run: true,
            max_bytes: None,
            resume: false,
        }),
        adapters.as_ref(),
    );
    let error = report.unwrap_err();
    assert_eq!(error.exit_code(), 26, "{error}");
    assert!(
        error.to_string().contains("sealed") || error.to_string().contains("control member"),
        "{error}"
    );
}

// ---------------------------------------------------------------------------
// metrics (the `metrics` feature)
// ---------------------------------------------------------------------------

#[cfg(feature = "metrics")]
fn moved_bytes_sample(text: &str) -> u64 {
    text.lines()
        .filter_map(|line| {
            line.strip_prefix("s3drive_chunks_rebalance_bytes_moved_total{")
                .or_else(|| line.strip_prefix("s3drive_chunks_rebalance_bytes_moved_total "))
        })
        .filter_map(|rest| rest.rsplit(' ').next())
        .filter_map(|value| value.trim().parse::<u64>().ok())
        .sum()
}

#[cfg(feature = "metrics")]
#[test]
fn drain_counts_the_moved_piece_bytes_in_the_scrape() {
    let mut world = World::new(
        "metrics-drain",
        &chunk_document("single", "4MiB"),
        &[("s3drive/data/a", 1 << 20)],
    );
    let holder = catalog_value(&world, "SELECT member_id FROM chunk_pieces LIMIT 1");
    let _ = crate::metrics::snapshot().unwrap();
    let before = moved_bytes_sample(&crate::metrics::snapshot().unwrap());
    let report = run_world(
        &world,
        PoolCommand::Member(MemberCommand::Drain(DrainArgs {
            pool: "prod".to_owned(),
            id: holder,
            max_bytes: None,
            max_moves: None,
            max_bandwidth: None,
            max_concurrency: None,
            dry_run: false,
        })),
    )
    .unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    let text = crate::metrics::snapshot().unwrap();
    let after = moved_bytes_sample(&text);
    assert!(
        after >= before + (1 << 20),
        "a drained piece must count its moved bytes:\n{text}"
    );
    world.close_and_drop();
}

#[cfg(feature = "metrics")]
#[test]
fn rebalance_counts_the_moved_piece_bytes_in_the_scrape() {
    let mut world = World::new(
        "metrics-rebalance",
        &chunk_document("single", "4MiB"),
        &[
            ("s3drive/data/a", 131_072),
            ("s3drive/data/b", 131_072),
            ("s3drive/data/c", 131_072),
            ("s3drive/data/d", 131_072),
        ],
    );
    // make r2 heavier so the plan moves pieces toward it (or away from it if
    // placement already filled r2); either way unequal weights force a move
    let document = std::fs::read_to_string(&world.context.config_path).unwrap();
    let weighted = document.replace(
        "bucket = \"r2-bucket\"",
        "bucket = \"r2-bucket\"\nweight = 4",
    );
    std::fs::write(&world.context.config_path, weighted).unwrap();
    let _ = crate::metrics::snapshot().unwrap();
    let before = moved_bytes_sample(&crate::metrics::snapshot().unwrap());
    let report = run_world(
        &world,
        PoolCommand::Rebalance(RebalanceArgs {
            name: "prod".to_owned(),
            dry_run: false,
            resume: false,
            max_bytes: Some(1 << 30),
            max_moves: Some(4),
            max_bandwidth: Some(50 * 1024 * 1024),
            max_concurrency: Some(1),
        }),
    )
    .unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(
        !report.text.contains("0 of 0 move(s) done"),
        "expected at least one move: {}",
        report.text
    );
    let text = crate::metrics::snapshot().unwrap();
    let after = moved_bytes_sample(&text);
    assert!(
        after >= before + 131_072,
        "a rebalanced piece must count its moved bytes:\n{text}"
    );
    world.close_and_drop();
}
