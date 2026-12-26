//! Chunk soak: a seeded random walk over the real chunk store, with a model as
//! the oracle, and a crash/restart every K steps.
//!
//! The walk mixes whole-object put/overwrite (CoW, zero-byte, chunk-boundary
//! sizes), range reads (offsets, both range shapes, EOF), head, delete, copy,
//! listing pages, multipart uploads (in order and out of order, completed and
//! aborted), snapshot pin create/delete and GC mark/sweep. Every few steps the
//! model is checked against the store: exact bytes, size, revision, listing,
//! ledger == piece bytes, refs/head agreement, no open rows or spool leaks, and
//! every active snapshot's pinned generation still has its chunks and pieces.
//!
//! The second test crashes every K steps: a put with bytes in flight is killed
//! mid-call (or its head/manifest write is cut), the store is dropped and
//! reopened over the same catalog file and fake buckets, recovery runs twice,
//! and the file has to come back as either its old self or its new self --
//! whole, at the right revision. Multipart crashes leave a stale upload the
//! recovery sweep must tear down.
//!
//! ## running a long one
//!
//! ```text
//! S3DRIVE_CHUNK_SOAK_STEPS=500 cargo test -p s3drive-fault-tests --test chunk_soak
//! S3DRIVE_CHUNK_SOAK_SEEDS=1,2,3,4 cargo test -p s3drive-fault-tests --test chunk_soak
//! ```
//!
//! A failure prints the seed, the step and the recent operations, so the next
//! step is `S3DRIVE_CHUNK_SOAK_SEEDS=<that seed>`.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod chunk_support;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chunk_support::*;
use s3drive_catalog::pool::model::ChunkEncoding as CatalogEncoding;
use s3drive_catalog::pool::model::PieceState;
use s3drive_core::{ByteRange, Revision, WriteCondition};
use s3drive_fault_tests::fleet::Method as WireMethod;
use s3drive_fault_tests::support::SplitMix64;
use s3drive_storage::{ListRequest, StorageError};

const KEYS: [&str; 5] = ["file/a", "file/b", "dir/c", "dir/d", "e"];

const DEFAULT_STEPS: usize = 40;
const DEFAULT_SEEDS: [u64; 2] = [0xC0DE_0001, 0xC0DE_0002];

fn steps_from_env() -> usize {
    match std::env::var("S3DRIVE_CHUNK_SOAK_STEPS") {
        Ok(value) => value
            .trim()
            .parse()
            .expect("S3DRIVE_CHUNK_SOAK_STEPS must be a number"),
        Err(_) => DEFAULT_STEPS,
    }
}

fn seeds_from_env() -> Vec<u64> {
    match std::env::var("S3DRIVE_CHUNK_SOAK_SEEDS") {
        Ok(list) => {
            let parsed: Vec<u64> = list
                .split(',')
                .filter(|part| !part.trim().is_empty())
                .map(|part| {
                    part.trim()
                        .parse()
                        .expect("S3DRIVE_CHUNK_SOAK_SEEDS is a comma-separated list of numbers")
                })
                .collect();
            assert!(
                !parsed.is_empty(),
                "S3DRIVE_CHUNK_SOAK_SEEDS named no seeds"
            );
            parsed
        }
        Err(_) => DEFAULT_SEEDS.to_vec(),
    }
}

#[derive(Clone)]
struct FileModel {
    bytes: Vec<u8>,
    revision: Revision,
    generation: u64,
}

#[derive(Clone)]
struct SnapshotModel {
    id: String,
    key: String,
    generation: u64,
}

#[derive(Default)]
struct Model {
    files: BTreeMap<String, FileModel>,
    snapshots: BTreeMap<String, SnapshotModel>,
    next_snapshot: u64,
}

struct Progress {
    seed: u64,
    step: usize,
    crashes: u32,
    files: usize,
    snapshots: usize,
    ops: Vec<String>,
}

impl Progress {
    fn note(&mut self, line: String) {
        self.ops.push(line);
        if self.ops.len() > 80 {
            let excess = self.ops.len() - 80;
            self.ops.drain(..excess);
        }
    }
}

struct Soak {
    world: ChunkWorld,
    rng: SplitMix64,
    model: Model,
    progress: Arc<Mutex<Progress>>,
}

impl Soak {
    fn new(seed: u64, progress: Arc<Mutex<Progress>>) -> Self {
        Self {
            world: ChunkWorld::new("chunk-soak", &[("a", "d1"), ("b", "d2"), ("c", "d3")]),
            rng: SplitMix64::new(seed),
            model: Model::default(),
            progress,
        }
    }

    fn note(&self, line: String) {
        self.progress.lock().unwrap().note(line);
    }

    fn pick_key(&mut self) -> &'static str {
        KEYS[self.rng.below(KEYS.len() as u64) as usize]
    }

    async fn run(&mut self, steps: usize, crash_every: usize) -> Result<(), String> {
        for step in 0..steps {
            self.progress.lock().unwrap().step = step;
            let outcome = if crash_every > 0 && step > 0 && step % crash_every == 0 {
                self.crash_step().await
            } else {
                self.step().await
            };
            outcome?;
            if step % 5 == 0 || step + 1 == steps {
                self.check_all().await?;
            }
        }
        Ok(())
    }

    async fn step(&mut self) -> Result<(), String> {
        let roll = self.rng.below(100);
        match roll {
            0..=23 => self.op_put().await,
            24..=33 => self.op_get_range().await,
            34..=39 => self.op_head().await,
            40..=45 => self.op_delete().await,
            46..=53 => self.op_copy().await,
            54..=59 => self.op_list().await,
            60..=73 => self.op_multipart().await,
            74..=79 => self.op_snapshot().await,
            80..=93 => self.op_gc().await,
            _ => self.op_head().await,
        }
    }

    fn random_len(&mut self) -> usize {
        if self.rng.below(10) == 0 {
            return match self.rng.below(3) {
                0 => CHUNK_SIZE as usize - 1,
                1 => CHUNK_SIZE as usize,
                _ => CHUNK_SIZE as usize + 1,
            };
        }
        match self.rng.below(7) {
            0 => 0,
            1 => 1,
            2 => 17,
            3 => 256,
            4 => 1000,
            5 => 4096,
            _ => 65_536,
        }
    }

    fn write_condition_for(&self, key: &str) -> WriteCondition {
        match self.model.files.get(key) {
            None => WriteCondition::CreateNew,
            Some(file) => WriteCondition::MatchEtag(revision_etag(&file.revision)),
        }
    }

    async fn op_put(&mut self) -> Result<(), String> {
        let key = self.pick_key();
        let len = self.random_len();
        let seed = (self.rng.next_u64() & 0xff) as u8;
        let data = content(seed, len);
        let condition = self.write_condition_for(key);
        self.note(format!("put {key} len={len} {condition:?}"));
        let outcome = self
            .world
            .put_cond(key, data.clone(), condition)
            .await
            .map_err(|error| format!("put {key} failed: {error:?}"))?;
        if outcome.size != len as u64 {
            return Err(format!(
                "put {key}: outcome size {} != {}",
                outcome.size, len
            ));
        }
        let generation = self
            .world
            .file_row(key)
            .ok_or_else(|| format!("put {key}: no file row after commit"))?
            .generation;
        self.model.files.insert(
            key.to_owned(),
            FileModel {
                bytes: data,
                revision: outcome.revision,
                generation,
            },
        );
        Ok(())
    }

    async fn op_get_range(&mut self) -> Result<(), String> {
        let absent_keys: Vec<&str> = KEYS
            .iter()
            .copied()
            .filter(|key| !self.model.files.contains_key(*key))
            .collect();
        if !absent_keys.is_empty() && self.rng.below(4) == 0 {
            let key = absent_keys[self.rng.below(absent_keys.len() as u64) as usize];
            self.note(format!("get_range {key} (expect NotFound)"));
            match self.world.get_range(key, ByteRange::open_ended(0)).await {
                Err(StorageError::NotFound { .. }) => return Ok(()),
                other => {
                    return Err(format!("get_range {key} on absent key answered {other:?}"));
                }
            }
        }
        if self.model.files.is_empty() {
            return Ok(());
        }
        let present_keys: Vec<&str> = KEYS
            .iter()
            .copied()
            .filter(|key| self.model.files.contains_key(*key))
            .collect();
        let key = present_keys[self.rng.below(present_keys.len() as u64) as usize];
        let file = self.model.files.get(key).unwrap().clone();
        let len = file.bytes.len() as u64;
        let start = match self.rng.below(5) {
            0 => 0,
            1 => 1,
            2 => len.saturating_sub(1),
            3 => len / 2,
            _ => self.rng.below(len.max(1)),
        };
        let (range, want_end) = if self.rng.below(2) == 0 {
            (ByteRange::open_ended(start), len)
        } else {
            let take = self.rng.below(len.max(1) + 2).max(1);
            let range = ByteRange::from_start_len(start, take).unwrap();
            (range, start.saturating_add(take).min(len))
        };
        let want_start = start.min(len);
        self.note(format!(
            "get_range {key} start={start} want={want_start}..{want_end}"
        ));
        let outcome = self
            .world
            .get_range(key, range)
            .await
            .map_err(|error| format!("get_range {key} failed: {error:?}"))?;
        let expected = &file.bytes[want_start as usize..want_end as usize];
        if outcome.data.as_ref() != expected {
            return Err(format!(
                "get_range {key} start={start}: {} bytes differ from the model",
                outcome.data.len()
            ));
        }
        if outcome.total_size != Some(len) {
            return Err(format!(
                "get_range {key}: total_size {:?} != Some({len})",
                outcome.total_size
            ));
        }
        if outcome.revision != file.revision {
            return Err(format!("get_range {key}: revision moved under a read"));
        }
        Ok(())
    }

    async fn op_head(&mut self) -> Result<(), String> {
        let key = self.pick_key();
        self.note(format!("head {key}"));
        match self.model.files.get(key).cloned() {
            None => match self.world.head_meta(key).await {
                Err(StorageError::NotFound { .. }) => Ok(()),
                other => Err(format!("head {key} on absent key answered {other:?}")),
            },
            Some(file) => {
                let meta = self
                    .world
                    .head_meta(key)
                    .await
                    .map_err(|error| format!("head {key} failed: {error:?}"))?;
                if meta.size != file.bytes.len() as u64 {
                    return Err(format!(
                        "head {key}: size {} != model {}",
                        meta.size,
                        file.bytes.len()
                    ));
                }
                if meta.revision != file.revision {
                    return Err(format!("head {key}: revision {:?} != model", meta.revision));
                }
                Ok(())
            }
        }
    }

    async fn op_delete(&mut self) -> Result<(), String> {
        let key = self.pick_key();
        if let Some(file) = self.model.files.get(key).cloned() {
            let rev = revision_etag(&file.revision);
            if self.rng.below(4) == 0 {
                let wrong = s3drive_core::Etag::new("\"c999-deadbeefdeadbeef\"").unwrap();
                self.note(format!("delete {key} with a wrong etag"));
                match self
                    .world
                    .delete_cond(key, s3drive_core::ReadCondition::new(Some(wrong), None))
                    .await
                {
                    Err(StorageError::PreconditionFailed) => {}
                    other => {
                        return Err(format!("delete {key} with a wrong etag answered {other:?}"));
                    }
                }
                return Ok(());
            }
            self.note(format!("delete {key}"));
            self.world
                .delete_cond(key, s3drive_core::ReadCondition::new(Some(rev), None))
                .await
                .map_err(|error| format!("delete {key} failed: {error:?}"))?;
            self.model.files.remove(key);
            match self.world.get_full(key).await {
                Err(StorageError::NotFound { .. }) => Ok(()),
                other => Err(format!("deleted {key} still reads: {other:?}")),
            }
        } else {
            self.note(format!("delete {key} (expect NotFound)"));
            match self
                .world
                .delete_cond(key, s3drive_core::ReadCondition::unconditional())
                .await
            {
                Err(StorageError::NotFound { .. }) => Ok(()),
                other => Err(format!("delete {key} on absent key answered {other:?}")),
            }
        }
    }

    async fn op_copy(&mut self) -> Result<(), String> {
        if self.model.files.is_empty() {
            return Ok(());
        }
        let files: Vec<(String, FileModel)> = self
            .model
            .files
            .iter()
            .map(|(key, file)| (key.clone(), file.clone()))
            .collect();
        let (source, source_file) = files[self.rng.below(files.len() as u64) as usize].clone();
        let source_index = KEYS.iter().position(|k| *k == source).unwrap();
        let offset = 1 + self.rng.below((KEYS.len() - 1) as u64) as usize;
        let dest = KEYS[(source_index + offset) % KEYS.len()];
        let condition = self.write_condition_for(dest);
        self.note(format!("copy {source} -> {dest} {condition:?}"));
        let outcome = self
            .world
            .copy_cond(
                &source,
                dest,
                s3drive_core::ReadCondition::unconditional(),
                condition,
            )
            .await
            .map_err(|error| format!("copy {source}->{dest} failed: {error:?}"))?;
        let generation = self
            .world
            .file_row(dest)
            .ok_or_else(|| format!("copy {dest}: no file row"))?
            .generation;
        self.model.files.insert(
            dest.to_owned(),
            FileModel {
                bytes: source_file.bytes,
                revision: outcome.revision,
                generation,
            },
        );
        Ok(())
    }

    async fn op_list(&mut self) -> Result<(), String> {
        let prefix = ["file/", "dir/", "", "e"][self.rng.below(4) as usize];
        self.note(format!("list prefix={prefix:?}"));
        let mut token: Option<String> = None;
        let mut seen = Vec::new();
        for _ in 0..64 {
            let mut request = ListRequest::new(prefix);
            request.max_keys = 2;
            request.continuation_token = token.clone();
            let page = self
                .world
                .list(request)
                .await
                .map_err(|error| format!("list {prefix:?} failed: {error:?}"))?;
            for entry in &page.entries {
                seen.push(entry.key.as_str().to_owned());
            }
            if !page.is_truncated {
                token = None;
                break;
            }
            token = page.next_continuation_token;
            if token.is_none() {
                return Err(format!("list {prefix:?}: truncated without a next token"));
            }
        }
        if token.is_some() {
            return Err(format!("list {prefix:?}: pagination never ended"));
        }
        let expected: Vec<String> = self
            .model
            .files
            .keys()
            .filter(|key| key.starts_with(prefix))
            .cloned()
            .collect();
        if seen != expected {
            return Err(format!(
                "list {prefix:?}: pages gave {seen:?}, model says {expected:?}"
            ));
        }
        Ok(())
    }

    async fn op_multipart(&mut self) -> Result<(), String> {
        let key = self.pick_key();
        let condition = self.write_condition_for(key);
        let abort = self.rng.below(4) == 0;
        let upload = self
            .world
            .create_upload(key)
            .await
            .map_err(|error| format!("create_multipart {key} failed: {error:?}"))?
            .upload_id;

        let big = self.rng.below(8) == 0;
        let part1 = content(
            (self.rng.next_u64() & 0xff) as u8,
            if big { CHUNK_SIZE as usize } else { 300 },
        );
        let part2 = content((self.rng.next_u64() & 0xff) as u8, 700);
        let out_of_order = self.rng.below(2) == 0;
        self.note(format!(
            "multipart {key} part1={} part2={} out_of_order={out_of_order} abort={abort}",
            part1.len(),
            part2.len()
        ));
        let (etag1, etag2) = if out_of_order {
            let second = self
                .world
                .upload_part(key, &upload, 2, part2.clone())
                .await
                .map_err(|error| format!("upload_part 2 {key} failed: {error:?}"))?
                .etag;
            let first = self
                .world
                .upload_part(key, &upload, 1, part1.clone())
                .await
                .map_err(|error| format!("upload_part 1 {key} failed: {error:?}"))?
                .etag;
            (first, second)
        } else {
            let first = self
                .world
                .upload_part(key, &upload, 1, part1.clone())
                .await
                .map_err(|error| format!("upload_part 1 {key} failed: {error:?}"))?
                .etag;
            let second = self
                .world
                .upload_part(key, &upload, 2, part2.clone())
                .await
                .map_err(|error| format!("upload_part 2 {key} failed: {error:?}"))?
                .etag;
            (first, second)
        };
        if abort {
            self.world
                .abort_upload(key, &upload)
                .await
                .map_err(|error| format!("abort_multipart {key} failed: {error:?}"))?;
            if upload_state(&self.world, upload.as_str()).is_some() {
                return Err(format!("aborted upload {upload} still has a row"));
            }
            if self.world.spool_upload_dir(upload.as_str()).exists() {
                return Err(format!("aborted upload {upload} left its spool"));
            }
            return Ok(());
        }
        let outcome = self
            .world
            .complete_upload(
                key,
                &upload,
                &[
                    (1, etag1.as_str().to_owned()),
                    (2, etag2.as_str().to_owned()),
                ],
                condition,
            )
            .await
            .map_err(|error| format!("complete_multipart {key} failed: {error:?}"))?;
        let mut bytes = part1;
        bytes.extend_from_slice(&part2);
        if outcome.size != Some(bytes.len() as u64) {
            return Err(format!(
                "complete_multipart {key}: size {:?} != {}",
                outcome.size,
                bytes.len()
            ));
        }
        let generation = self
            .world
            .file_row(key)
            .ok_or_else(|| format!("multipart {key}: no file row"))?
            .generation;
        self.model.files.insert(
            key.to_owned(),
            FileModel {
                bytes,
                revision: outcome.revision,
                generation,
            },
        );
        Ok(())
    }

    async fn op_snapshot(&mut self) -> Result<(), String> {
        if self.rng.below(2) == 0 {
            let Some((key, file)) = self
                .model
                .files
                .iter()
                .map(|(key, file)| (key.clone(), file.clone()))
                .nth(self.rng.below(self.model.files.len().max(1) as u64) as usize)
            else {
                return Ok(());
            };
            let Some(sha) = self
                .world
                .file_row(&key)
                .and_then(|row| row.manifest_sha256)
            else {
                return Ok(());
            };
            let id = format!("snap-{}", self.model.next_snapshot);
            self.model.next_snapshot += 1;
            self.note(format!(
                "snapshot create {id} {key} gen={}",
                file.generation
            ));
            let now = now_real_ms();
            let id_for_tx = id.clone();
            let key_for_tx = key.clone();
            self.world.write(|tx| -> Result<(), TestErr> {
                let new = s3drive_catalog::pool::snapshots::NewSnapshot {
                    id: id_for_tx.clone(),
                    name: None,
                    record_key: format!(".s3drive/chunks/snapshots/{id_for_tx}.json"),
                };
                s3drive_catalog::pool::snapshots::create_snapshot(tx, new, now)
                    .map_err(|e| TestErr(e.to_string()))?;
                let reference = s3drive_catalog::pool::snapshots::NewSnapshotRef {
                    file_key: key_for_tx.clone(),
                    generation: file.generation,
                    manifest_sha256: sha,
                };
                s3drive_catalog::pool::snapshots::snapshot_add_ref(tx, &id_for_tx, reference)
                    .map_err(|e| TestErr(e.to_string()))?;
                Ok(())
            });
            self.model.snapshots.insert(
                id.clone(),
                SnapshotModel {
                    id,
                    key,
                    generation: file.generation,
                },
            );
            Ok(())
        } else {
            let Some(snapshot) = self
                .model
                .snapshots
                .values()
                .nth(self.rng.below(self.model.snapshots.len().max(1) as u64) as usize)
                .cloned()
            else {
                return Ok(());
            };
            self.note(format!("snapshot delete {}", snapshot.id));
            let id = snapshot.id.clone();
            self.world.write(|tx| -> Result<(), TestErr> {
                s3drive_catalog::pool::snapshots::snapshot_mark_deleting(tx, &id)
                    .map_err(|e| TestErr(e.to_string()))?;
                s3drive_catalog::pool::snapshots::snapshot_delete(tx, &id)
                    .map_err(|e| TestErr(e.to_string()))?;
                Ok(())
            });
            self.model.snapshots.remove(&snapshot.id);
            Ok(())
        }
    }

    async fn op_gc(&mut self) -> Result<(), String> {
        let now = now_real_ms() + 5;
        self.note("gc mark+sweep".to_owned());
        let plan = self.world.gc_mark(now).await;
        let report = self.world.gc_sweep(now, 0).await;
        self.note(format!(
            "gc plan={} swept_chunks={} swept_pieces={} deferred={} protected={}",
            plan.candidates,
            report.swept_chunks,
            report.swept_pieces,
            report.deferred,
            report.protected_again
        ));
        Ok(())
    }

    async fn crash_step(&mut self) -> Result<(), String> {
        self.progress.lock().unwrap().crashes += 1;
        let kind = self.rng.below(5);
        if kind == 4 {
            return self.crash_multipart().await;
        }
        let key = self.pick_key();
        let old = self.model.files.get(key).cloned();
        let len = 512 + self.rng.below(2048) as usize;
        let new_bytes = content((self.rng.next_u64() & 0xff) as u8, len);
        let condition = match &old {
            None => WriteCondition::CreateNew,
            Some(file) => WriteCondition::MatchEtag(revision_etag(&file.revision)),
        };
        self.note(format!(
            "crash put {key} kind={kind} len={len} old={}",
            old.is_some()
        ));
        match kind {
            0 => self.world.hub_arm(
                Some(WireMethod::Put),
                Some("chunks/r/"),
                0,
                Effect::HangBefore,
            ),
            1 => self.world.hub_arm(
                Some(WireMethod::Put),
                Some("chunks/r/"),
                0,
                Effect::HangAfter,
            ),
            2 => self
                .world
                .probe("a")
                .arm_put_after("/heads/", Wire::Unavailable),
            _ => self
                .world
                .probe("a")
                .arm_put_before("/manifests/", Wire::Unavailable),
        }
        let _ = drop_after(
            Duration::from_millis(60),
            self.world.put_cond(key, new_bytes.clone(), condition),
        )
        .await;

        self.world.crash();
        self.world.mount();
        let report = self.world.recover_twice().await;
        self.note(format!(
            "crash recovered rolled_forward={} rolled_back={} changes={}",
            report.rolled_forward, report.rolled_back, report.changes
        ));

        match self.world.get_full(key).await {
            Ok(bytes) if bytes == new_bytes => {
                // Roll-forward or the head landed: the new content is whole.
                let meta = self
                    .world
                    .head_meta(key)
                    .await
                    .map_err(|error| format!("crash {key}: new head unreadable: {error:?}"))?;
                let generation = self
                    .world
                    .file_row(key)
                    .ok_or_else(|| format!("crash {key}: no file row"))?
                    .generation;
                self.model.files.insert(
                    key.to_owned(),
                    FileModel {
                        bytes: new_bytes,
                        revision: meta.revision,
                        generation,
                    },
                );
            }
            Ok(bytes) => match &old {
                Some(file) if file.bytes == bytes => {
                    // The transaction rolled back: the file is its old self.
                }
                _ => {
                    return Err(format!(
                        "crash {key}: file holds {} bytes that are neither the old ({} guessed) nor the new ({}) content",
                        bytes.len(),
                        old.as_ref().map_or(0, |f| f.bytes.len()),
                        new_bytes.len()
                    ));
                }
            },
            Err(StorageError::NotFound { .. }) => {
                if old.is_some() {
                    return Err(format!("crash {key}: an existing file disappeared"));
                }
            }
            Err(error) => {
                return Err(format!(
                    "crash {key}: read after recovery failed: {error:?}"
                ));
            }
        }
        Ok(())
    }

    async fn crash_multipart(&mut self) -> Result<(), String> {
        let key = self.pick_key();
        self.note(format!("crash multipart {key}"));
        let upload = self
            .world
            .create_upload(key)
            .await
            .map_err(|error| format!("crash multipart create {key}: {error:?}"))?
            .upload_id;
        let big = self.rng.below(4) == 0;
        let part = content(
            (self.rng.next_u64() & 0xff) as u8,
            if big { CHUNK_SIZE as usize } else { 500 },
        );
        self.world
            .upload_part(key, &upload, 1, part)
            .await
            .map_err(|error| format!("crash multipart upload_part {key}: {error:?}"))?;
        self.world.crash();
        self.world.mount();
        // The stale window covers the upload: recovery tears it down.
        self.world.recover_twice().await;
        if self.world.count_open_uploads() != 0 {
            return Err(format!(
                "crash multipart {key}: upload left open after recovery"
            ));
        }
        if self.world.spool_upload_dir(upload.as_str()).exists() {
            return Err(format!("crash multipart {key}: spool left behind"));
        }
        // The model's file is unchanged: it was never published.
        match (self.model.files.get(key), self.world.get_full(key).await) {
            (None, Err(StorageError::NotFound { .. })) => Ok(()),
            (Some(file), Ok(bytes)) if file.bytes == bytes => Ok(()),
            (Some(_), Err(StorageError::NotFound { .. })) => Err(format!(
                "crash multipart {key}: the existing file disappeared"
            )),
            _ => Err(format!(
                "crash multipart {key}: the file changed without a commit"
            )),
        }
    }

    async fn check_all(&mut self) -> Result<(), String> {
        {
            let mut guard = self.progress.lock().unwrap();
            guard.files = self.model.files.len();
            guard.snapshots = self.model.snapshots.len();
        }
        for (key, file) in &self.model.files {
            let got = self
                .world
                .get_full(key)
                .await
                .map_err(|error| format!("check {key}: read failed: {error:?}"))?;
            if got.len() != file.bytes.len() || got != file.bytes {
                return Err(format!(
                    "check {key}: store holds {} bytes, model {}",
                    got.len(),
                    file.bytes.len()
                ));
            }
            let meta = self
                .world
                .head_meta(key)
                .await
                .map_err(|error| format!("check {key}: head failed: {error:?}"))?;
            if meta.size != file.bytes.len() as u64 {
                return Err(format!(
                    "check {key}: head size {} != model {}",
                    meta.size,
                    file.bytes.len()
                ));
            }
            if meta.revision != file.revision {
                return Err(format!("check {key}: head revision moved"));
            }
            let row = self
                .world
                .file_row(key)
                .ok_or_else(|| format!("check {key}: no file row"))?;
            if row.generation != file.generation {
                return Err(format!(
                    "check {key}: generation {} != model {}",
                    row.generation, file.generation
                ));
            }
        }
        for key in KEYS {
            if self.model.files.contains_key(key) {
                continue;
            }
            match self.world.get_full(key).await {
                Err(StorageError::NotFound { .. }) => {}
                other => return Err(format!("check {key}: absent key answered {other:?}")),
            }
        }

        let page = self
            .world
            .list_prefix("")
            .await
            .map_err(|error| format!("check list: {error:?}"))?;
        let listed: Vec<String> = page
            .entries
            .iter()
            .map(|entry| entry.key.as_str().to_owned())
            .collect();
        let expected: Vec<String> = self.model.files.keys().cloned().collect();
        if listed != expected {
            return Err(format!(
                "check list: store lists {listed:?}, model has {expected:?}"
            ));
        }

        // Every active snapshot's pinned generation still owns its chunks,
        // ready rows and present pieces.
        for snapshot in self.model.snapshots.values() {
            let generation = self
                .world
                .read(|conn| {
                    s3drive_catalog::pool::generation_get(conn, &snapshot.key, snapshot.generation)
                })
                .ok_or_else(|| {
                    format!(
                        "snapshot {} of {} gen {} lost its generation row",
                        snapshot.id, snapshot.key, snapshot.generation
                    )
                })?;
            if generation.size == 0 {
                continue;
            }
            let refs = self.world.refs(&snapshot.key, snapshot.generation);
            if refs.is_empty() {
                return Err(format!(
                    "snapshot {} of {} gen {} lost its refs",
                    snapshot.id, snapshot.key, snapshot.generation
                ));
            }
            for reference in refs {
                let chunk = self
                    .world
                    .chunk(reference.chunk_id.as_str())
                    .ok_or_else(|| {
                        format!(
                            "snapshot {}: chunk {} is gone",
                            snapshot.id, reference.chunk_id
                        )
                    })?;
                if !chunk.ready {
                    return Err(format!(
                        "snapshot {}: chunk {} is not ready",
                        snapshot.id, reference.chunk_id
                    ));
                }
                let pieces = self.world.pieces_of(reference.chunk_id.as_str());
                let expected_pieces = match chunk.encoding {
                    CatalogEncoding::Ec42 => 6,
                    CatalogEncoding::Raw => usize::from(chunk.copies).max(1),
                };
                if pieces.len() != expected_pieces {
                    return Err(format!(
                        "snapshot {}: chunk {} has {} pieces, expected {expected_pieces}",
                        snapshot.id,
                        reference.chunk_id,
                        pieces.len()
                    ));
                }
                for piece in pieces {
                    if piece.state != PieceState::Present {
                        return Err(format!(
                            "snapshot {}: piece {} of {} is {:?}",
                            snapshot.id, piece.piece_index, reference.chunk_id, piece.state
                        ));
                    }
                    if self
                        .world
                        .fake_member(&piece.member_id)
                        .object(&piece.physical_key)
                        .is_none()
                    {
                        return Err(format!(
                            "snapshot {}: piece {} of {} is missing on {}",
                            snapshot.id, piece.piece_index, reference.chunk_id, piece.member_id
                        ));
                    }
                }
            }
        }

        // These panic on a broken invariant; the test harness prints the shared
        // progress (seed, step, recent ops) when the seed task unwinds.
        self.world.check_recovery_clean();
        self.world.check_invariants().await;
        Ok(())
    }
}

/// Error type for the catalog closures that go through `ChunkWorld::write`.
#[derive(Debug)]
#[allow(dead_code)]
struct TestErr(String);

impl From<rusqlite::Error> for TestErr {
    fn from(error: rusqlite::Error) -> Self {
        TestErr(error.to_string())
    }
}

async fn run_soaks(with_crashes: bool) {
    let steps = steps_from_env();
    let seeds = seeds_from_env();
    let crash_every = if with_crashes { (steps / 10).max(3) } else { 0 };
    let mut tasks = Vec::new();
    for seed in seeds {
        let progress = Arc::new(Mutex::new(Progress {
            seed,
            step: 0,
            crashes: 0,
            files: 0,
            snapshots: 0,
            ops: Vec::new(),
        }));
        let shared = Arc::clone(&progress);
        let task = tokio::spawn(async move {
            let mut soak = Soak::new(seed, shared);
            let outcome = soak.run(steps, crash_every).await;
            (outcome, soak.progress)
        });
        tasks.push((task, progress));
    }
    for (task, progress) in tasks {
        match task.await {
            Ok((Ok(()), progress)) => {
                let guard = progress.lock().unwrap();
                eprintln!(
                    "[chunk-soak] seed {}: {steps} steps, {} files, {} snapshots, {:?}",
                    guard.seed,
                    guard.files,
                    guard.snapshots,
                    if with_crashes {
                        format!("{} crashes", guard.crashes)
                    } else {
                        "plain run".to_owned()
                    }
                );
                assert!(
                    guard.files > 0,
                    "seed {} never left a file behind, so it proved nothing",
                    guard.seed
                );
                if with_crashes {
                    assert!(
                        guard.crashes > 0,
                        "seed {} never crashed, so the restart path was not exercised",
                        guard.seed
                    );
                }
            }
            Ok((Err(error), progress)) => {
                let guard = progress.lock().unwrap();
                panic!(
                    "chunk soak seed {} failed at step {}: {error}\nrecent ops:\n{}\nrerun: S3DRIVE_CHUNK_SOAK_SEEDS={} S3DRIVE_CHUNK_SOAK_STEPS={} cargo test -p s3drive-fault-tests --test chunk_soak -- --nocapture",
                    guard.seed,
                    guard.step,
                    guard.ops.join("\n"),
                    guard.seed,
                    steps
                );
            }
            Err(join) => {
                let guard = progress.lock().unwrap();
                panic!(
                    "chunk soak seed {} panicked at step {}: {join}\nrecent ops:\n{}\nrerun: S3DRIVE_CHUNK_SOAK_SEEDS={} S3DRIVE_CHUNK_SOAK_STEPS={} cargo test -p s3drive-fault-tests --test chunk_soak -- --nocapture",
                    guard.seed,
                    guard.step,
                    guard.ops.join("\n"),
                    guard.seed,
                    steps
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seeded_mix_of_chunk_operations_keeps_the_store_and_the_model_in_step() {
    run_soaks(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_every_k_steps_leaves_whole_files_and_a_clean_recovery() {
    run_soaks(true).await;
}
