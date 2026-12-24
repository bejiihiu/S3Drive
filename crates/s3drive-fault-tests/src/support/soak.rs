//! A seeded, model-based soak runner.
//!
//! ## why a model and not a script
//!
//! the point of a long run is the *mixture*: a create that lands next to an
//! append, a truncate that grows a file through a block boundary, a rename
//! between two commits, a delete of a file that never had an object. a script
//! names those; a random walk with a model behind it finds the combinations
//! nobody thought to name -- and, crucially, says what the right answer was.
//!
//! so the oracle is here: [`Model`] holds every path the run believes in with
//! the exact bytes it should have and the revision it was last seen with.
//! [`Soak::check_all`] reads the volume back through the engine and compares.
//! an invariant that fails prints the seed, the step and the operations that
//! led there, so a failure is a command, not a mystery.
//!
//! ## invariants (each one is a way a real volume breaks)
//!
//! - every model file has the model's size and the model's **content**;
//! - every directory lists exactly the model's children (nothing leaked,
//!   nothing lost, no delete-pending entry left behind);
//! - the index holds exactly one entry per model node;
//! - a file's revision moves **only** when a write committed, and a committed
//!   file always has a revision;
//! - nothing holds open state and no staging file survives a closed handle;
//! - after a crash: every committed file is intact, and the one file that had
//!   bytes in flight is either the old file or the new one, whole -- never a
//!   mix, never zeros, never short.
//!
//! ## determinism
//!
//! one [`SplitMix64`](super::SplitMix64) seeded per run drives every choice.
//! no task scheduling, no clocks, no sleeps: the same seed replays the same
//! operations. `S3DRIVE_SOAK_STEPS` and `S3DRIVE_SOAK_SEEDS` lengthen a run
//! without changing what it does for the steps it shares with a short one.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Instant;

use bytes::Bytes;
use s3drive_fs::{Access, FileEngine};
use s3drive_namespace::{EntryKind, Revision};

use super::{Session, SplitMix64, World, describe, payload_of};

/// The file a crash leaves with uncommitted bytes: the old content and the
/// content that was about to be committed. after the restart the volume has
/// to hold one of them, whole.
struct Pending {
    path: String,
    old: Vec<u8>,
    new: Vec<u8>,
    /// What the index said right before the in-flight write. the crash may not
    /// move it, because nothing was journalled.
    base_revision: Revision,
}

/// One node of the oracle tree.
#[derive(Debug, Clone)]
pub enum Node {
    Dir,
    File(File),
}

/// A file the run believes in.
#[derive(Debug, Clone)]
pub struct File {
    /// The bytes the file must serve.
    pub content: Vec<u8>,
    /// The revision last observed in the index.
    pub revision: Revision,
    /// A write committed since the last check, so the revision is *allowed*
    /// to have moved.
    pub dirty: bool,
}

/// The oracle: every path the run believes in.
#[derive(Debug, Default)]
pub struct Model {
    nodes: BTreeMap<String, Node>,
}

impl Model {
    /// A model with only the volume root.
    pub fn new() -> Self {
        let mut nodes = BTreeMap::new();
        nodes.insert(String::new(), Node::Dir);
        Self { nodes }
    }

    /// Every directory path, root first.
    pub fn dirs(&self) -> Vec<String> {
        self.nodes
            .iter()
            .filter(|(_, node)| matches!(node, Node::Dir))
            .map(|(path, _)| path.clone())
            .collect()
    }

    /// Every file path.
    pub fn files(&self) -> Vec<String> {
        self.nodes
            .iter()
            .filter(|(_, node)| matches!(node, Node::File(_)))
            .map(|(path, _)| path.clone())
            .collect()
    }

    /// Whether the path is in the model at all.
    pub fn contains(&self, path: &str) -> bool {
        self.nodes.contains_key(path)
    }

    /// One file, if the path names one.
    pub fn file(&self, path: &str) -> Option<&File> {
        match self.nodes.get(path) {
            Some(Node::File(file)) => Some(file),
            _ => None,
        }
    }

    fn file_mut(&mut self, path: &str) -> Option<&mut File> {
        match self.nodes.get_mut(path) {
            Some(Node::File(file)) => Some(file),
            _ => None,
        }
    }

    /// Direct child names of a directory, sorted the way the index lists them
    /// (comparison key then exact name).
    pub fn children(&self, dir: &str) -> Vec<String> {
        let mut names: Vec<String> = self
            .nodes
            .keys()
            .filter(|path| !path.is_empty() && parent_of(path) == dir)
            .map(|path| base_name(path).to_owned())
            .collect();
        names.sort();
        names
    }

    /// Nodes in the model, root included.
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    /// True when the model holds nothing but the root.
    pub fn is_empty(&self) -> bool {
        self.nodes.len() <= 1
    }

    fn insert_file(&mut self, path: String, content: Vec<u8>) {
        let dirty = !content.is_empty();
        self.nodes.insert(
            path,
            Node::File(File {
                content,
                revision: Revision::none(),
                dirty,
            }),
        );
    }

    fn insert_dir(&mut self, path: String) {
        self.nodes.insert(path, Node::Dir);
    }

    fn remove(&mut self, path: &str) {
        self.nodes.remove(path);
    }

    fn rename(&mut self, from: &str, to: &str) {
        // a directory takes everything under it along, so the rewrite has to
        // cover the whole subtree, not just the node named
        let prefix = format!("{from}/");
        let moved: Vec<(String, Node)> = self
            .nodes
            .iter()
            .filter(|(path, _)| path.as_str() == from || path.starts_with(&prefix))
            .map(|(path, node)| (path.clone(), node.clone()))
            .collect();
        for (path, node) in moved {
            let suffix = path[from.len()..].to_owned();
            self.nodes.remove(&path);
            self.nodes.insert(format!("{to}{suffix}"), node);
        }
    }

    fn apply_write(&mut self, path: &str, content: Vec<u8>) {
        if let Some(file) = self.file_mut(path)
            && file.content != content
        {
            file.content = content;
            file.dirty = true;
        }
    }
}

/// `""` for a top-level path.
fn parent_of(path: &str) -> &str {
    path.rsplit_once('/').map_or("", |(parent, _)| parent)
}

fn base_name(path: &str) -> &str {
    path.rsplit_once('/').map_or(path, |(_, name)| name)
}

fn child_path(dir: &str, name: &str) -> String {
    if dir.is_empty() {
        name.to_owned()
    } else {
        format!("{dir}/{name}")
    }
}

/// Whether `path` is the directory `dir` or something inside it. the index
/// refuses a move that would make a directory its own ancestor, and the model
/// has to agree about which destinations those are.
fn is_within(dir: &str, path: &str) -> bool {
    path == dir || path.starts_with(&format!("{dir}/"))
}

fn failed(what: &str, error: &dyn std::fmt::Debug) -> String {
    format!("{what}: {error:?}")
}

/// Read a whole file through the engine, the way a caller would.
pub async fn read_file(engine: &FileEngine, path: &str) -> Result<Bytes, String> {
    let entry = engine
        .getattr(path)
        .await
        .map_err(|error| failed(&format!("getattr({path})"), &error))?;
    let len = usize::try_from(entry.size)
        .map_err(|_| format!("{path}: {} bytes does not fit in usize", entry.size))?;
    let handle = engine
        .open(path, Access::Read)
        .await
        .map_err(|error| failed(&format!("open({path})"), &error))?;
    let data = handle
        .read_at(0, len)
        .await
        .map_err(|error| failed(&format!("read({path})"), &error))?;
    handle
        .close()
        .await
        .map_err(|error| failed(&format!("close({path})"), &error))?;
    Ok(data)
}

/// The operation journal: what the run did, in order, for the failure message.
pub struct OpLog {
    seed: u64,
    lines: Vec<String>,
}

impl OpLog {
    fn new(seed: u64) -> Self {
        Self {
            seed,
            lines: Vec::new(),
        }
    }

    fn push(&mut self, line: impl Into<String>) {
        self.lines.push(line.into());
    }

    /// How many operations of each kind the run performed, for the one-line
    /// summary a soak prints when it is done.
    pub fn summary(&self) -> String {
        let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
        for line in &self.lines {
            let kind = line.split(' ').next().unwrap_or(line);
            *counts.entry(kind).or_default() += 1;
        }
        counts
            .into_iter()
            .map(|(kind, count)| format!("{kind}={count}"))
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// The last `n` operations, numbered from their position in the run.
    pub fn tail(&self, n: usize) -> String {
        let start = self.lines.len().saturating_sub(n);
        self.lines[start..]
            .iter()
            .enumerate()
            .map(|(offset, line)| format!("{:>5}. {line}", start + offset + 1))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Write the whole journal next to the temp files and hand back the path.
    pub fn dump(&self) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "s3drive-soak-{}-{}.log",
            self.seed,
            std::process::id()
        ));
        let _ = std::fs::write(&path, self.lines.join("\n"));
        path
    }

    /// Operations recorded so far.
    pub fn len(&self) -> usize {
        self.lines.len()
    }

    /// True before the first operation.
    pub fn is_empty(&self) -> bool {
        self.lines.is_empty()
    }
}

/// The most files the model carries. see [`Soak::one_op`]: a bounded tree is
/// what keeps a long run's invariant checks from dominating the run.
const MAX_FILES: usize = 20;

/// Below this the run always creates: a small tree is a poor mix.
const MIN_FILES: usize = 4;

/// One seeded run: a mounted world, a model, and the operations that keep the
/// two honest.
pub struct Soak {
    world: World,
    mounted: Option<Session>,
    /// The oracle. a test may read it to make its own point.
    pub model: Model,
    rng: SplitMix64,
    log: OpLog,
    seed: u64,
    step: usize,
    check_every: usize,
    crash_every: Option<usize>,
    restarts: usize,
}

impl Soak {
    /// Mount `world` and start a run for `seed`.
    pub async fn start(world: World, seed: u64) -> Self {
        let mounted = world.mount().await;
        let mut log = OpLog::new(seed);
        log.push("mount");
        Self {
            world,
            mounted: Some(mounted),
            model: Model::new(),
            rng: SplitMix64::new(seed),
            log,
            seed,
            step: 0,
            check_every: 32,
            crash_every: None,
            restarts: 0,
        }
    }

    /// How many operations run between two full invariant checks.
    pub fn set_check_every(&mut self, steps: usize) {
        assert!(steps > 0, "a check interval of zero never checks");
        self.check_every = steps;
    }

    /// Crash and remount every `steps` operations. `None` keeps the run
    /// uninterrupted.
    pub fn set_crash_every(&mut self, steps: Option<usize>) {
        self.crash_every = steps;
    }

    /// Steps executed so far.
    pub fn steps(&self) -> usize {
        self.step
    }

    /// Crash-restart cycles completed.
    pub fn restarts(&self) -> usize {
        self.restarts
    }

    /// One line: how many operations of each kind the run performed.
    pub fn summary(&self) -> String {
        self.log.summary()
    }

    /// The failure message for a test to panic with: seed, step, the last
    /// operations, and where the full journal went.
    pub fn report(&self, error: &str) -> String {
        let path = self.log.dump();
        format!(
            "soak failed: {error}\n\
             seed: {} (S3DRIVE_SOAK_SEEDS={})\n\
             failed at step {} of {} recorded operations\n\
             crash-restart cycles: {}\n\
             files: {} dirs: {}\n\
             last operations:\n{}\n\
             full journal: {}",
            self.seed,
            self.seed,
            self.step,
            self.log.len(),
            self.restarts,
            self.model.files().len(),
            self.model.dirs().len(),
            self.log.tail(40),
            path.display()
        )
    }

    fn engine(&self) -> FileEngine {
        self.mounted
            .as_ref()
            .expect("the soak always has a mount between operations")
            .engine
            .clone()
    }

    /// Run `steps` operations, checking every `check_every` of them.
    ///
    /// # Errors
    ///
    /// The first broken invariant, as text: the caller prints
    /// [`Soak::report`] with it so the seed and the replay path are visible.
    pub async fn run(&mut self, steps: usize) -> Result<(), String> {
        let started = Instant::now();
        for _ in 0..steps {
            self.step += 1;
            let outcome = match self.crash_every {
                Some(every) if self.step.is_multiple_of(every) => self.crash_round().await,
                _ => self.one_op().await,
            };
            outcome.map_err(|what| format!("step {}: {what}", self.step))?;
            if self.step.is_multiple_of(self.check_every) {
                self.check_all()
                    .await
                    .map_err(|what| format!("after step {}: {what}", self.step))?;
            }
            if steps >= 10_000 && self.step.is_multiple_of(10_000) {
                eprintln!(
                    "[soak seed {}] step {} in {:?}: {} files, {} dirs, {} restarts",
                    self.seed,
                    self.step,
                    started.elapsed(),
                    self.model.files().len(),
                    self.model.dirs().len(),
                    self.restarts
                );
            }
        }
        self.check_all()
            .await
            .map_err(|what| format!("at the end of the run: {what}"))
    }

    // -- the invariants ----------------------------------------------------

    /// Compare the whole volume against the model. this is the oracle: size,
    /// content, listing, entry count, revision stability, leaked open state
    /// and leaked staging, all at once.
    ///
    /// # Errors
    ///
    /// The first disagreement, described well enough to name the bug.
    pub async fn check_all(&mut self) -> Result<(), String> {
        let engine = self.engine();
        // leaked local state is checked *before* anything reads the volume: a
        // read adopts staging and its close commits it, so a leak would be
        // cleaned up by the very check that is supposed to report it
        let open = engine.local_state_count().await;
        if open != 0 {
            return Err(format!(
                "{open} entries hold open state after every handle was closed"
            ));
        }
        let session = self
            .mounted
            .as_ref()
            .expect("the soak always has a mount between operations");
        let paths = self.model.files();
        for path in &paths {
            let id = engine
                .getattr(path)
                .await
                .map_err(|error| failed(&format!("getattr({path})"), &error))?
                .id;
            let staging = session.world.staging_path(id);
            if staging.exists() {
                return Err(format!(
                    "{path} left a staging file behind after its handle closed: {}",
                    staging.display()
                ));
            }
        }

        for path in paths {
            let expected = self.model.file(&path).expect("listed as a file").clone();
            let entry = engine
                .getattr(&path)
                .await
                .map_err(|error| failed(&format!("getattr({path})"), &error))?;
            if entry.kind != EntryKind::File {
                return Err(format!(
                    "{path} is a {:?} in the index and a file in the model",
                    entry.kind
                ));
            }
            if entry.size != expected.content.len() as u64 {
                return Err(format!(
                    "{path}: the index says {} bytes, the model says {} (revision {:?})",
                    entry.size,
                    expected.content.len(),
                    entry.revision
                ));
            }
            if expected.dirty {
                if entry.revision == expected.revision {
                    return Err(format!(
                        "{path}: bytes were written but the revision is still {:?}",
                        entry.revision
                    ));
                }
                let file = self.model.file_mut(&path).expect("just looked it up");
                file.revision = entry.revision.clone();
                file.dirty = false;
            } else if entry.revision != expected.revision {
                return Err(format!(
                    "{path}: the revision moved from {:?} to {:?} without a write",
                    expected.revision, entry.revision
                ));
            }
            if !expected.content.is_empty() && entry.revision.etag.is_none() {
                return Err(format!(
                    "{path}: {} committed bytes and no revision",
                    expected.content.len()
                ));
            }
            let served = read_file(&engine, &path).await?;
            if served.as_ref() != expected.content.as_slice() {
                return Err(format!(
                    "{path}: the engine served {} bytes, the model has {}; first difference at \
                     byte {:?}",
                    served.len(),
                    expected.content.len(),
                    first_difference(served.as_ref(), &expected.content)
                ));
            }
        }

        let dirs = self.model.dirs();
        for dir in dirs {
            let children = engine
                .list(&dir)
                .await
                .map_err(|error| failed(&format!("list({dir:?})"), &error))?;
            let mut listed = Vec::with_capacity(children.len());
            for child in children {
                if child.is_delete_pending() {
                    return Err(format!(
                        "{} in {dir:?} is still delete-pending after remove() returned",
                        child.name
                    ));
                }
                listed.push(child.name);
            }
            let expected = self.model.children(&dir);
            if listed != expected {
                return Err(format!(
                    "listing of {dir:?} is {listed:?}, the model says {expected:?}"
                ));
            }
        }

        let count = {
            let index = engine.index();
            let guard = index.lock().await;
            guard
                .entry_count()
                .map_err(|error| failed("entry_count", &error))?
        };
        if count != self.model.len() {
            return Err(format!(
                "the index holds {count} entries, the model has {} (root included)",
                self.model.len()
            ));
        }
        Ok(())
    }

    // -- operations --------------------------------------------------------

    async fn one_op(&mut self) -> Result<(), String> {
        let engine = self.engine();
        let choice = self.rng.below(13);
        // keep the tree bounded: the soak is about the *mixture*, not about
        // volume (that is what the 5000-file test is for), and a bounded tree
        // is what keeps a 50k-step run from spending all its time in the
        // invariant checks -- those are linear in the model and run every
        // batch, so an unbounded model makes a long run quadratic
        let file_count = self.model.files().len();
        if file_count < MIN_FILES {
            return self.op_create(&engine).await;
        }
        if choice <= 1 {
            if file_count < MAX_FILES {
                return self.op_create(&engine).await;
            }
            // at the cap a "create" becomes a delete, so the tree stops
            // growing and the run keeps turning over instead of piling up
            let files = self.model.files();
            let path = files[self.rng.below(files.len() as u64) as usize].clone();
            return self.op_delete(&engine, &path).await;
        }
        if choice == 11 {
            return self.op_directory(&engine).await;
        }
        if choice == 12 {
            return self.op_dir_move(&engine).await;
        }
        let files = self.model.files();
        let path = files[self.rng.below(files.len() as u64) as usize].clone();
        match choice {
            2 => self.op_overwrite(&engine, &path).await,
            3 => self.op_append(&engine, &path).await,
            4 => self.op_truncate(&engine, &path).await,
            5 => self.op_grow(&engine, &path).await,
            6 => self.op_sparse(&engine, &path).await,
            7 => self.op_verify(&engine, &path).await,
            8 => self.op_rename(&engine, &path, false).await,
            9 => self.op_rename(&engine, &path, true).await,
            _ => self.op_delete(&engine, &path).await,
        }
    }

    /// Bytes for the next write: mostly tiny, sometimes a few blocks, so a
    /// file regularly crosses a block boundary.
    fn fresh_bytes(&mut self) -> Vec<u8> {
        let pick = self.rng.below(16);
        let len = if pick == 0 {
            200 + self.rng.below(600)
        } else {
            pick
        };
        payload_of(self.rng.next_u64(), len)
    }

    /// A name no live node in `dir` uses.
    fn fresh_name(&mut self, dir: &str) -> String {
        loop {
            let name = format!("f{:04x}", self.rng.below(0x1_0000));
            if !self.model.contains(&child_path(dir, &name)) {
                return name;
            }
        }
    }

    async fn op_create(&mut self, engine: &FileEngine) -> Result<(), String> {
        let dirs = self.model.dirs();
        let dir = dirs[self.rng.below(dirs.len() as u64) as usize].clone();
        let name = self.fresh_name(&dir);
        let path = child_path(&dir, &name);
        let data = self.fresh_bytes();
        let entry = engine
            .create_file(&dir, &name)
            .await
            .map_err(|error| failed(&format!("create {path}"), &error))?;
        if data.is_empty() {
            // created and never written: no revision, no object, no staging
            self.model.insert_file(path.clone(), data);
            self.log.push(format!("create {path} (empty, uncommitted)"));
            return Ok(());
        }
        let handle = engine
            .open_entry(entry, Access::ReadWrite)
            .await
            .map_err(|error| failed(&format!("open {path}"), &error))?;
        handle
            .write_at(0, &data)
            .await
            .map_err(|error| failed(&format!("write {path}"), &error))?;
        handle
            .close()
            .await
            .map_err(|error| failed(&format!("close {path}"), &error))?;
        let len = data.len();
        self.model.insert_file(path.clone(), data);
        self.log.push(format!("create {path} {len} bytes"));
        Ok(())
    }

    async fn op_overwrite(&mut self, engine: &FileEngine, path: &str) -> Result<(), String> {
        let data = self.fresh_bytes();
        let handle = engine
            .open(path, Access::ReadWrite)
            .await
            .map_err(|error| failed(&format!("open {path}"), &error))?;
        handle
            .write_at(0, &data)
            .await
            .map_err(|error| failed(&format!("write {path}"), &error))?;
        handle
            .truncate(data.len() as u64)
            .await
            .map_err(|error| failed(&format!("truncate {path}"), &error))?;
        handle
            .close()
            .await
            .map_err(|error| failed(&format!("close {path}"), &error))?;
        let len = data.len();
        self.model.apply_write(path, data);
        self.log.push(format!("overwrite {path} -> {len} bytes"));
        Ok(())
    }

    async fn op_append(&mut self, engine: &FileEngine, path: &str) -> Result<(), String> {
        let tail = self.fresh_bytes();
        if tail.is_empty() {
            return Ok(());
        }
        let at = self
            .model
            .file(path)
            .expect("picked from the model")
            .content
            .len() as u64;
        let handle = engine
            .open(path, Access::ReadWrite)
            .await
            .map_err(|error| failed(&format!("open {path}"), &error))?;
        handle
            .write_at(at, &tail)
            .await
            .map_err(|error| failed(&format!("append {path}"), &error))?;
        handle
            .close()
            .await
            .map_err(|error| failed(&format!("close {path}"), &error))?;
        let mut content = self
            .model
            .file(path)
            .expect("just looked it up")
            .content
            .clone();
        content.extend_from_slice(&tail);
        let len = content.len();
        self.model.apply_write(path, content);
        self.log
            .push(format!("append {path} at {at} -> {len} bytes"));
        Ok(())
    }

    async fn op_truncate(&mut self, engine: &FileEngine, path: &str) -> Result<(), String> {
        let len = self
            .model
            .file(path)
            .expect("picked from the model")
            .content
            .len();
        if len == 0 {
            return self.op_overwrite(engine, path).await;
        }
        let target = self.rng.below(len as u64);
        let handle = engine
            .open(path, Access::ReadWrite)
            .await
            .map_err(|error| failed(&format!("open {path}"), &error))?;
        handle
            .truncate(target)
            .await
            .map_err(|error| failed(&format!("truncate {path}"), &error))?;
        handle
            .close()
            .await
            .map_err(|error| failed(&format!("close {path}"), &error))?;
        let mut content = self
            .model
            .file(path)
            .expect("just looked it up")
            .content
            .clone();
        content.truncate(target as usize);
        self.model.apply_write(path, content);
        self.log.push(format!("truncate {path} {len} -> {target}"));
        Ok(())
    }

    async fn op_grow(&mut self, engine: &FileEngine, path: &str) -> Result<(), String> {
        let len = self
            .model
            .file(path)
            .expect("picked from the model")
            .content
            .len();
        let target = len as u64 + 1 + self.rng.below(48);
        let handle = engine
            .open(path, Access::ReadWrite)
            .await
            .map_err(|error| failed(&format!("open {path}"), &error))?;
        handle
            .truncate(target)
            .await
            .map_err(|error| failed(&format!("truncate {path}"), &error))?;
        handle
            .close()
            .await
            .map_err(|error| failed(&format!("close {path}"), &error))?;
        let mut content = self
            .model
            .file(path)
            .expect("just looked it up")
            .content
            .clone();
        content.resize(target as usize, 0);
        self.model.apply_write(path, content);
        self.log
            .push(format!("truncate {path} {len} -> {target} (zeros)"));
        Ok(())
    }

    /// A write past the end: the gap is not written, so it must read back as
    /// zeros -- the shape a seek-then-write takes.
    async fn op_sparse(&mut self, engine: &FileEngine, path: &str) -> Result<(), String> {
        let tail = self.fresh_bytes();
        if tail.is_empty() {
            return Ok(());
        }
        let len = self
            .model
            .file(path)
            .expect("picked from the model")
            .content
            .len();
        let gap = 1 + self.rng.below(32);
        let offset = len as u64 + gap;
        let handle = engine
            .open(path, Access::ReadWrite)
            .await
            .map_err(|error| failed(&format!("open {path}"), &error))?;
        handle
            .write_at(offset, &tail)
            .await
            .map_err(|error| failed(&format!("sparse write {path}"), &error))?;
        handle
            .close()
            .await
            .map_err(|error| failed(&format!("close {path}"), &error))?;
        let mut content = self
            .model
            .file(path)
            .expect("just looked it up")
            .content
            .clone();
        content.resize(offset as usize, 0);
        content.extend_from_slice(&tail);
        let new_len = content.len();
        self.model.apply_write(path, content);
        self.log.push(format!(
            "sparse write {path} at {offset} (hole {gap}) -> {new_len} bytes"
        ));
        Ok(())
    }

    async fn op_verify(&mut self, engine: &FileEngine, path: &str) -> Result<(), String> {
        let expected = self
            .model
            .file(path)
            .expect("picked from the model")
            .content
            .clone();
        let served = read_file(engine, path).await?;
        if served.as_ref() != expected.as_slice() {
            return Err(format!(
                "read {path} right after the write: served {} bytes, model {} bytes, first \
                 difference at byte {:?}",
                served.len(),
                expected.len(),
                first_difference(served.as_ref(), &expected)
            ));
        }
        self.log
            .push(format!("read {path} ({} bytes ok)", served.len()));
        Ok(())
    }

    async fn op_rename(
        &mut self,
        engine: &FileEngine,
        path: &str,
        move_dirs: bool,
    ) -> Result<(), String> {
        if !self.world.mode.is_managed() {
            return Ok(());
        }
        let parent = parent_of(path).to_owned();
        let dir = if move_dirs {
            let dirs = self.model.dirs();
            dirs[self.rng.below(dirs.len() as u64) as usize].clone()
        } else {
            parent
        };
        let mut name = self.fresh_name(&dir);
        let mut target = child_path(&dir, &name);
        // renaming to the path it already has is a no-op, not a test
        while target == path {
            name = self.fresh_name(&dir);
            target = child_path(&dir, &name);
        }
        let id = engine
            .getattr(path)
            .await
            .map_err(|error| failed(&format!("getattr({path})"), &error))?
            .id;
        let parent_id = engine
            .getattr(&dir)
            .await
            .map_err(|error| failed(&format!("getattr({dir:?})"), &error))?
            .id;
        engine
            .rename(id, parent_id, &name)
            .await
            .map_err(|error| failed(&format!("rename {path} -> {target}"), &error))?;
        self.model.rename(path, &target);
        self.log.push(format!("rename {path} -> {target}"));
        Ok(())
    }

    async fn op_delete(&mut self, engine: &FileEngine, path: &str) -> Result<(), String> {
        engine
            .remove(path)
            .await
            .map_err(|error| failed(&format!("remove {path}"), &error))?;
        self.model.remove(path);
        self.log.push(format!("delete {path}"));
        Ok(())
    }

    /// Create a directory, or remove an empty one: the tree changes shape
    /// instead of only growing.
    async fn op_directory(&mut self, engine: &FileEngine) -> Result<(), String> {
        let dirs = self.model.dirs();
        let empty: Vec<String> = dirs
            .iter()
            .filter(|dir| !dir.is_empty() && self.model.children(dir).is_empty())
            .cloned()
            .collect();
        if !empty.is_empty() && (dirs.len() >= 5 || self.rng.below(2) == 1) {
            let dir = empty[self.rng.below(empty.len() as u64) as usize].clone();
            engine
                .remove(&dir)
                .await
                .map_err(|error| failed(&format!("rmdir {dir}"), &error))?;
            self.model.remove(&dir);
            self.log.push(format!("rmdir {dir}"));
            return Ok(());
        }
        if dirs.len() >= 5 {
            return Ok(());
        }
        let parent = dirs[self.rng.below(dirs.len() as u64) as usize].clone();
        let name = self.fresh_name(&parent);
        let path = child_path(&parent, &name);
        engine
            .create_dir(&parent, &name)
            .await
            .map_err(|error| failed(&format!("mkdir {path}"), &error))?;
        self.model.insert_dir(path.clone());
        self.log.push(format!("mkdir {path}"));
        Ok(())
    }

    /// Move a directory -- with everything under it -- somewhere else in the
    /// tree. One in five picks a destination *inside* the directory itself:
    /// the index has to refuse that as a cycle, and a refused move has to
    /// leave the tree exactly as it was.
    async fn op_dir_move(&mut self, engine: &FileEngine) -> Result<(), String> {
        if !self.world.mode.is_managed() {
            return Ok(());
        }
        let dirs = self.model.dirs();
        let movable: Vec<String> = dirs.iter().filter(|dir| !dir.is_empty()).cloned().collect();
        if movable.is_empty() {
            return Ok(());
        }
        let dir = movable[self.rng.below(movable.len() as u64) as usize].clone();
        let inside: Vec<String> = dirs
            .iter()
            .filter(|other| is_within(&dir, other))
            .cloned()
            .collect();
        let cycle = self.rng.below(5) == 0;
        let target = if cycle {
            inside[self.rng.below(inside.len() as u64) as usize].clone()
        } else {
            let outside: Vec<String> = dirs
                .iter()
                .filter(|other| !is_within(&dir, other))
                .cloned()
                .collect();
            if outside.is_empty() {
                return Ok(());
            }
            outside[self.rng.below(outside.len() as u64) as usize].clone()
        };
        let name = self.fresh_name(&target);
        let to = child_path(&target, &name);
        let id = engine
            .getattr(&dir)
            .await
            .map_err(|error| failed(&format!("getattr({dir:?})"), &error))?
            .id;
        let parent_id = engine
            .getattr(&target)
            .await
            .map_err(|error| failed(&format!("getattr({target:?})"), &error))?
            .id;
        let outcome = engine.rename(id, parent_id, &name).await;
        if cycle {
            if outcome.is_ok() {
                return Err(format!(
                    "moving {dir:?} into {target:?}, which is inside it, was allowed: the tree \
                     now has a directory for its own ancestor"
                ));
            }
            self.log.push(format!("refused cyclic move {dir} -> {to}"));
            return Ok(());
        }
        outcome.map_err(|error| failed(&format!("move dir {dir} -> {to}"), &error))?;
        self.model.rename(&dir, &to);
        self.log.push(format!("move dir {dir} -> {to}"));
        Ok(())
    }

    // -- crash and restart -------------------------------------------------

    /// Stage bytes on one file without closing it, drop the mount the way a
    /// dead process does, mount again, settle the journal, and check that the
    /// file came back as either its old self or its new self, whole.
    async fn crash_round(&mut self) -> Result<(), String> {
        let pending = if self.rng.below(4) == 0 {
            None // one clean restart in four: no bytes in flight at all
        } else {
            self.stage_in_flight().await?
        };
        let session = self
            .mounted
            .take()
            .expect("the soak always has a mount between operations");
        let world = session.crash();
        self.log.push("crash (no flush, no close)");
        let session = world.mount().await;
        self.log.push("remount");
        let report = session
            .engine
            .recover()
            .await
            .map_err(|error| failed("recover", &error))?;
        self.log.push(format!("recover: {}", describe(&report)));
        if !report.failed.is_empty() {
            return Err(format!(
                "recovery could not settle what the crash left: {}",
                describe(&report)
            ));
        }
        self.mounted = Some(session);
        self.restarts += 1;
        if let Some(pending) = pending {
            self.settle(pending).await?;
        }
        let open_journal = {
            let index = self.engine().index();
            let guard = index.lock().await;
            guard
                .list_pending_journal()
                .map_err(|error| failed("list_pending_journal", &error))?
                .len()
        };
        if open_journal != 0 {
            return Err(format!(
                "{open_journal} journal operations are still open after recovery"
            ));
        }
        self.check_all().await
    }

    /// Write bytes into a file and deliberately not close the handle: the
    /// bytes live in staging, the index has not moved, and the crash takes
    /// the engine down with them.
    async fn stage_in_flight(&mut self) -> Result<Option<Pending>, String> {
        let files = self.model.files();
        if files.is_empty() {
            return Ok(None);
        }
        let path = files[self.rng.below(files.len() as u64) as usize].clone();
        let old = self
            .model
            .file(&path)
            .expect("picked from the model")
            .content
            .clone();
        let base = self.engine().getattr(&path).await.map_err(|error| {
            failed(
                &format!("getattr({path}) before the in-flight write"),
                &error,
            )
        })?;
        if base.size != old.len() as u64 {
            return Err(format!(
                "{path}: the index says {} bytes and the model says {} before the crash",
                base.size,
                old.len()
            ));
        }
        let mut data = self.fresh_bytes();
        if data.is_empty() {
            data = vec![0x5A; 3];
        }
        let append = self.rng.below(2) == 1;
        let offset = if append { old.len() as u64 } else { 0 };
        let handle = self
            .engine()
            .open(&path, Access::ReadWrite)
            .await
            .map_err(|error| failed(&format!("open {path} for the in-flight write"), &error))?;
        handle
            .write_at(offset, &data)
            .await
            .map_err(|error| failed(&format!("in-flight write {path}"), &error))?;
        // no close on purpose: the crash below is the "process died" moment
        drop(handle);
        // a write replaces a *range*: what recovery would commit is the old
        // file with the written bytes spliced in, not the written bytes alone
        let mut new = old.clone();
        let end = offset as usize + data.len();
        new.resize(new.len().max(end), 0);
        new[offset as usize..end].copy_from_slice(&data);
        self.log.push(format!(
            "in-flight write {path} at {offset} ({} bytes), handle dropped",
            data.len()
        ));
        Ok(Some(Pending {
            path,
            old,
            new,
            base_revision: base.revision,
        }))
    }

    async fn settle(&mut self, pending: Pending) -> Result<(), String> {
        let engine = self.engine();
        let recorded = pending.base_revision.clone();
        // nothing was journalled (the write never flushed), so the crash must
        // not have moved the index: the volume comes back claiming the old
        // bytes, whatever staging is still sitting on disk
        let before = engine
            .getattr(&pending.path)
            .await
            .map_err(|error| failed(&format!("getattr({})", pending.path), &error))?;
        if before.revision != recorded {
            return Err(format!(
                "{}: the crash moved the index from {recorded:?} to {:?} without a journal row",
                pending.path, before.revision
            ));
        }
        if before.size != pending.old.len() as u64 {
            return Err(format!(
                "{}: the crash left the index at {} bytes, the committed file was {}",
                pending.path,
                before.size,
                pending.old.len()
            ));
        }

        // whatever the dead writer staged is still on disk, and committing it
        // is what the engine does the next time the file is touched; do it
        // explicitly so the run does not depend on the read path doing it
        engine
            .flush_entry(before.id)
            .await
            .map_err(|error| failed(&format!("flush_entry({})", pending.path), &error))?;

        let served = read_file(&engine, &pending.path).await?;
        let which = if served.as_ref() == pending.old.as_slice() {
            "the old file"
        } else if served.as_ref() == pending.new.as_slice() {
            "the new file"
        } else {
            return Err(format!(
                "after the crash {} is neither the old file ({} bytes) nor the new one ({} \
                 bytes): it serves {} bytes, first difference at byte {:?}; the staged bytes \
                 were not allowed to land half-way",
                pending.path,
                pending.old.len(),
                pending.new.len(),
                served.len(),
                first_difference(served.as_ref(), &pending.new)
            ));
        };
        self.log
            .push(format!("settled {} as {which}", pending.path));
        let entry = engine
            .getattr(&pending.path)
            .await
            .map_err(|error| failed(&format!("getattr({})", pending.path), &error))?;
        if entry.size != served.len() as u64 {
            return Err(format!(
                "{}: settled as {which} ({} bytes) but the index says {} bytes",
                pending.path,
                served.len(),
                entry.size
            ));
        }
        if let Some(file) = self.model.file_mut(&pending.path) {
            file.content = served.to_vec();
            // a crash is exactly the place where the revision is allowed to
            // move without the model having recorded a write
            file.revision = entry.revision;
            file.dirty = false;
        }
        Ok(())
    }
}

/// Where two byte slices first disagree, for a failure message that names a
/// byte instead of a size.
pub fn first_difference(left: &[u8], right: &[u8]) -> Option<usize> {
    let shared = left.len().min(right.len());
    (0..shared).find(|&index| left[index] != right[index]).or({
        if left.len() == right.len() {
            None
        } else {
            Some(shared)
        }
    })
}
