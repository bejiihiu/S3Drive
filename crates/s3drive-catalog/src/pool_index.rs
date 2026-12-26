//! The pool's namespace index, rebuilt from the chunk catalog (`chunk_files`).
//!
//! A pool mount lists its tree from its own index (`mounts/<pool>/index.db`).
//! Managed files created through the mount already have an index entry whose
//! data object is `s3drive/data/<entry id>`; the chunk catalog knows them by
//! that same key, so a rebuild refreshes their size and revision
//! (`c<generation>-<sha16>`). Foreign keys (`foreign/<member>/<key>`) are
//! adopted at their logical path (`<key>`), with `entries.object_key` holding
//! the full chunk file key so the fs resolves reads through `chunk_files`.
//!
//! ## What a pass may and may not do
//!
//! - **Idempotent.** A path already bound to the same key is refreshed in place;
//!   a second pass over an unchanged catalog changes nothing.
//! - **Never overwrites.** A path the index already holds for a different key,
//!   or held by a file where the key wants a directory (or the reverse), is a
//!   counted conflict, not a replacement.
//! - **Bounded.** Live rows are read in keyset pages (`file_key > last`,
//!   `LIMIT batch`), so memory is one page, never the whole catalog.
//! - **Cancellable.** The pass checks the token before each page and each row;
//!   what it adopted stays, and the next pass continues from zero because every
//!   adopted path is now known.
//! - **Honest about names.** A key Windows cannot represent (`CON.txt`, a
//!   backslash, an empty segment) is counted and never received a mangled name;
//!   a key under the managed service prefix is the pool's own layout, not a
//!   user file, and is counted separately.

use std::time::{Duration, SystemTime};

use s3drive_core::ObjectKey;
use s3drive_metadata::NamespaceStore;
use s3drive_namespace::{EntryId, EntryKind, EntryState, LogicalPath, NamespaceMode, Revision};

use crate::error::{CatalogError, Result};
use crate::pool::files::{FileListQuery, list_live_files};
use crate::pool::{FileRow, FileState, PoolCatalog, file_revision};

/// How many examples of a conflict or an unusable key a report keeps.
const EXAMPLES: usize = 10;

/// How many rows one catalog read returns when the caller states no batch.
const DEFAULT_BATCH: usize = 500;

/// One catalog object as the index needs it: its key, size, revision and times.
#[derive(Debug, Clone, Copy)]
pub struct CatalogObject<'a> {
    /// The pool catalog's file key — what the fs layer addresses.
    pub key: &'a str,
    /// Logical size in bytes.
    pub size: u64,
    /// Pool revision: `c<generation>-<sha16>`.
    pub revision: &'a str,
    /// Creation time, ms since the unix epoch.
    pub created_at_ms: u64,
    /// Last modification time, ms since the unix epoch.
    pub modified_at_ms: u64,
}

impl<'a> CatalogObject<'a> {
    /// The object a live chunk file row describes, when the row is a committed
    /// generation (generation >= 1 with a manifest digest).
    pub fn of_row(row: &'a FileRow, revision: &'a str) -> Self {
        Self {
            key: &row.file_key,
            size: row.size,
            revision,
            created_at_ms: row.created_at_ms,
            modified_at_ms: row.modified_at_ms,
        }
    }
}

/// What one adoption did to the index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdoptResult {
    /// A new entry was created at the key's logical path.
    Adopted,
    /// The path already exists bound to the same key; its size, revision and
    /// mtime were refreshed from the catalog.
    Refreshed,
    /// The key is under the managed service prefix: the pool's own layout, not
    /// a user file.
    Service,
    /// The key cannot be a Windows path (or is not a valid object key).
    Unsafe {
        /// Why the key was refused.
        reason: String,
    },
    /// The path is already held by something else; nothing was overwritten.
    Conflict {
        /// What holds the path, or why it cannot be used.
        reason: String,
    },
    /// A managed key named an entry the index does not hold (the mount index is
    /// behind; the entry id is in the key but the tree row is gone).
    MissingEntry,
}

/// One adoption's result, plus how many directories it created on the way.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdoptOutcome {
    /// What the index now says about the key.
    pub result: AdoptResult,
    /// Directories created under the root to hold the file.
    pub dirs_created: usize,
}

/// Bind one catalog object into `index` at its logical path.
///
/// A foreign key `foreign/<member>/<key>` lands at `<key>`; any other key is
/// split on `/`. Every parent segment must resolve to an active directory
/// (created when missing), and the leaf becomes an adopted file entry whose
/// `object_key` is the full chunk file key. An existing entry at the path is
/// never replaced: the same key is [`AdoptResult::Refreshed`], anything else is
/// [`AdoptResult::Conflict`].
///
/// # Errors
///
/// [`CatalogError::NotManaged`] for a native namespace (there is no explicit
/// key to adopt), and any index failure the creates return.
pub fn adopt_object(
    index: &mut dyn NamespaceStore,
    mode: &NamespaceMode,
    object: &CatalogObject<'_>,
    now: SystemTime,
) -> Result<AdoptOutcome> {
    let NamespaceMode::Managed(managed) = mode else {
        return Err(CatalogError::NotManaged);
    };
    if managed.is_service_key(object.key) {
        return Ok(outcome(AdoptResult::Service, 0));
    }
    if let Err(error) = ObjectKey::new(object.key.to_owned()) {
        return Ok(outcome(
            AdoptResult::Unsafe {
                reason: error.to_string(),
            },
            0,
        ));
    }
    let path_text = logical_path_of(object.key);
    let segments: Vec<String> = path_text.split('/').map(str::to_owned).collect();
    let path = match LogicalPath::from_segments(segments) {
        Ok(path) => path,
        Err(error) => {
            return Ok(outcome(
                AdoptResult::Unsafe {
                    reason: error.to_string(),
                },
                0,
            ));
        }
    };
    let Some((name, parents)) = path.segments().split_last() else {
        return Ok(outcome(
            AdoptResult::Unsafe {
                reason: "the key names no file".to_owned(),
            },
            0,
        ));
    };

    let mut dirs_created = 0usize;
    let mut parent: EntryId = index.root_id();
    for segment in parents {
        match index.lookup_child(parent, segment)? {
            Some(child)
                if child.kind == EntryKind::Directory && child.state == EntryState::Active =>
            {
                parent = child.id;
            }
            Some(child) if child.kind == EntryKind::Directory => {
                return Ok(outcome(
                    AdoptResult::Conflict {
                        reason: format!("directory {segment:?} is delete-pending"),
                    },
                    dirs_created,
                ));
            }
            Some(_) => {
                return Ok(outcome(
                    AdoptResult::Conflict {
                        reason: format!("a file named {segment:?} is in the way"),
                    },
                    dirs_created,
                ));
            }
            None => {
                let created = index.create_dir(parent, segment, now)?;
                dirs_created += 1;
                parent = created.id;
            }
        }
    }

    let revision = Revision {
        etag: Some(object.revision.to_owned()),
        version_id: None,
    };
    let modified = system_time(object.modified_at_ms).unwrap_or(now);
    match index.lookup_child(parent, name)? {
        Some(existing) if existing.kind == EntryKind::File && existing.object_key == object.key => {
            index.update_file(existing.id, object.size, revision, modified)?;
            return Ok(outcome(AdoptResult::Refreshed, dirs_created));
        }
        Some(existing) if existing.kind == EntryKind::File => {
            return Ok(outcome(
                AdoptResult::Conflict {
                    reason: format!(
                        "the path is bound to another key ({:?})",
                        existing.object_key
                    ),
                },
                dirs_created,
            ));
        }
        Some(_) => {
            return Ok(outcome(
                AdoptResult::Conflict {
                    reason: format!("a directory is named {name:?}"),
                },
                dirs_created,
            ));
        }
        None => {}
    }

    let entry = index.adopt_file(parent, name, object.size, revision, object.key, now)?;
    let created = system_time(object.created_at_ms).unwrap_or(now);
    index.set_times(entry.id, Some(created), Some(modified), Some(modified))?;
    Ok(outcome(AdoptResult::Adopted, dirs_created))
}

fn outcome(result: AdoptResult, dirs_created: usize) -> AdoptOutcome {
    AdoptOutcome {
        result,
        dirs_created,
    }
}

fn system_time(ms: u64) -> Option<SystemTime> {
    SystemTime::UNIX_EPOCH.checked_add(Duration::from_millis(ms))
}

/// `foreign/<member>/<key>` -> `<key>`; anything else keeps the key as is.
fn logical_path_of(file_key: &str) -> &str {
    if let Some(rest) = file_key.strip_prefix("foreign/")
        && let Some((_, key)) = rest.split_once('/')
        && !key.is_empty()
    {
        return key;
    }
    file_key
}

/// Where a reload sends its running numbers after each catalog page.
pub type PoolProgressSink = Box<dyn Fn(&PoolRebuildProgress) + Send + Sync>;

/// The numbers a progress line prints while a reload walks the catalog.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PoolRebuildProgress {
    /// Live catalog rows looked at so far.
    pub objects: u64,
    /// Files adopted so far.
    pub files: u64,
    /// Directories created so far.
    pub dirs: u64,
    /// Paths that were already bound to their key.
    pub already_known: u64,
    /// Paths left alone because something else holds them.
    pub conflicts: u64,
}

/// Knobs for one reload pass.
pub struct PoolRebuildOptions {
    /// Live rows per catalog read (at least 1, at most the catalog's page cap).
    /// Bounds memory, not a transaction: every adopted entry commits on its own.
    pub batch: usize,
    /// Called after each page, from the walking loop.
    pub progress: Option<PoolProgressSink>,
}

impl PoolRebuildOptions {
    /// 500 rows a page, no progress sink.
    #[must_use]
    pub fn new() -> Self {
        Self {
            batch: DEFAULT_BATCH,
            progress: None,
        }
    }

    /// Read this many catalog rows at a time (`0` is read as one).
    #[must_use]
    pub fn with_batch(mut self, batch: usize) -> Self {
        self.batch = batch.clamp(1, crate::pool::LIST_PAGE_MAX_KEYS);
        self
    }

    /// Receive the running numbers after each page.
    #[must_use]
    pub fn with_progress(
        mut self,
        sink: impl Fn(&PoolRebuildProgress) + Send + Sync + 'static,
    ) -> Self {
        self.progress = Some(Box::new(sink));
        self
    }
}

impl Default for PoolRebuildOptions {
    fn default() -> Self {
        Self::new()
    }
}

/// What one reload pass did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PoolRebuildReport {
    /// Live catalog rows seen.
    pub objects: u64,
    /// Files adopted into the index.
    pub files: u64,
    /// Managed entries or known foreign entries whose size, revision and mtime
    /// were refreshed from the catalog.
    pub refreshed: u64,
    /// Directories created for them.
    pub dirs: u64,
    /// Paths already bound to the same key and already up to date.
    pub already_known: u64,
    /// Paths left alone because another entry holds them.
    pub conflicts: u64,
    /// Up to ten of those keys, escaped and shortened.
    pub conflict_examples: Vec<String>,
    /// Keys under the managed service prefix, skipped as the pool's own layout.
    pub service: u64,
    /// Keys Windows (or the key rules) cannot represent, skipped.
    pub unsafe_names: u64,
    /// Up to ten of those keys, escaped and shortened.
    pub unsafe_examples: Vec<String>,
    /// Managed keys whose entry id has no row in the mount index.
    pub missing_entries: u64,
    /// Live rows whose generation is not committed yet (generation 0 or no
    /// manifest digest).
    pub uncommitted: u64,
    /// Sum of the sizes of the committed live rows seen.
    pub bytes: u64,
    /// The pass stopped early because the token tripped.
    pub cancelled: bool,
}

impl PoolRebuildReport {
    /// A one-line summary for a terminal.
    #[must_use]
    pub fn render(&self) -> String {
        let mut line = format!(
            "indexed {} from the pool catalog: {} adopted, {} refreshed, {} created, {} already \
             bound, {} left alone",
            crate::count(self.objects, "object", "objects"),
            crate::count(self.files, "file", "files"),
            self.refreshed,
            crate::count(self.dirs, "directory", "directories"),
            self.already_known,
            crate::count(self.conflicts, "conflict", "conflicts"),
        );
        if !self.conflict_examples.is_empty() {
            line.push_str(&format!(" (e.g. {})", self.conflict_examples.join(", ")));
        }
        if self.service > 0 {
            line.push_str(&format!(
                "; {} skipped as the pool's own",
                crate::count(self.service, "service key", "service keys")
            ));
        }
        if self.unsafe_names > 0 {
            line.push_str(&format!(
                "; {} skipped as unrepresentable on Windows",
                crate::count(self.unsafe_names, "key", "keys")
            ));
            if !self.unsafe_examples.is_empty() {
                line.push_str(&format!(" (e.g. {})", self.unsafe_examples.join(", ")));
            }
        }
        if self.missing_entries > 0 {
            line.push_str(&format!(
                "; {} managed file(s) with no index entry",
                self.missing_entries
            ));
        }
        if self.uncommitted > 0 {
            line.push_str(&format!(
                "; {} uncommitted file(s) skipped",
                self.uncommitted
            ));
        }
        if self.cancelled {
            line.push_str("; stopped early on request, run it again to finish");
        }
        line
    }

    fn progress(&self) -> PoolRebuildProgress {
        PoolRebuildProgress {
            objects: self.objects,
            files: self.files,
            dirs: self.dirs,
            already_known: self.already_known,
            conflicts: self.conflicts,
        }
    }

    fn note_example(&mut self, kind: Example, key: &str) {
        let slot = match kind {
            Example::Conflict => &mut self.conflict_examples,
            Example::Unsafe => &mut self.unsafe_examples,
        };
        if slot.len() < EXAMPLES {
            slot.push(showable(key));
        }
    }
}

enum Example {
    Conflict,
    Unsafe,
}

/// Rebuild a pool's namespace index from its chunk catalog.
///
/// Walks `chunk_files` live rows in key order, one bounded page at a time:
/// managed keys refresh their existing entry by entry id, foreign keys are
/// adopted at their logical path. A path the index already holds for something
/// else is never overwritten; it is a counted conflict.
///
/// `mode` has to be the managed namespace the pool mount uses; a native mode
/// has no catalog-addressed keys and is refused with [`CatalogError::NotManaged`].
///
/// # Errors
///
/// [`CatalogError::NotManaged`] for a native mode, a catalog read that fails,
/// and any index failure the adoption returns. Cancellation is not an error:
/// the report says `cancelled` and what landed stays.
pub fn rebuild_pool_index(
    index: &mut dyn NamespaceStore,
    catalog: &PoolCatalog,
    mode: &NamespaceMode,
    options: PoolRebuildOptions,
    now: SystemTime,
    cancel: tokio_util::sync::CancellationToken,
) -> Result<PoolRebuildReport> {
    let NamespaceMode::Managed(managed) = mode else {
        return Err(CatalogError::NotManaged);
    };
    let batch = options.batch.clamp(1, crate::pool::LIST_PAGE_MAX_KEYS);
    let data_prefix = managed.data_prefix();
    let mut report = PoolRebuildReport::default();
    let mut after: Option<String> = None;

    loop {
        if cancel.is_cancelled() {
            report.cancelled = true;
            break;
        }
        let page = catalog.read(|conn| {
            list_live_files(
                conn,
                &FileListQuery {
                    prefix: "",
                    delimiter: None,
                    after_key: after.as_deref(),
                    max_keys: batch,
                },
            )
        })?;
        if page.entries.is_empty() {
            break;
        }
        for row in &page.entries {
            if cancel.is_cancelled() {
                report.cancelled = true;
                break;
            }
            if row.state != FileState::Live {
                continue;
            }
            report.objects += 1;
            let Some(sha) = row
                .manifest_sha256
                .as_deref()
                .filter(|_| row.generation >= 1)
            else {
                report.uncommitted += 1;
                continue;
            };
            let revision = file_revision(row.generation, sha).map_err(CatalogError::Pool)?;
            report.bytes = report.bytes.saturating_add(row.size);
            adopt_row(index, mode, &data_prefix, row, &revision, now, &mut report)?;
        }
        if report.cancelled {
            break;
        }
        if let Some(sink) = options.progress.as_ref() {
            sink(&report.progress());
        }
        if !page.is_truncated {
            break;
        }
        after = page.next_after;
    }
    Ok(report)
}

fn adopt_row(
    index: &mut dyn NamespaceStore,
    mode: &NamespaceMode,
    data_prefix: &str,
    row: &FileRow,
    revision: &str,
    now: SystemTime,
    report: &mut PoolRebuildReport,
) -> Result<()> {
    // managed key: s3drive/data/<entry id> refreshes the entry that already
    // exists; the entry id is the bridge, not the path text
    if let Some(raw_id) = row.file_key.strip_prefix(data_prefix)
        && let Ok(id) = raw_id.parse::<EntryId>()
    {
        return match index.get_entry(id)? {
            Some(_) => {
                let modified = system_time(row.modified_at_ms).unwrap_or(now);
                let rev = Revision {
                    etag: Some(revision.to_owned()),
                    version_id: None,
                };
                index.update_file(id, row.size, rev, modified)?;
                report.refreshed += 1;
                Ok(())
            }
            None => {
                report.missing_entries += 1;
                Ok(())
            }
        };
    }
    let object = CatalogObject {
        key: &row.file_key,
        size: row.size,
        revision,
        created_at_ms: row.created_at_ms,
        modified_at_ms: row.modified_at_ms,
    };
    let adopted = adopt_object(index, mode, &object, now)?;
    report.dirs += adopted.dirs_created as u64;
    match adopted.result {
        AdoptResult::Adopted => report.files += 1,
        AdoptResult::Refreshed => report.refreshed += 1,
        AdoptResult::MissingEntry => report.missing_entries += 1,
        AdoptResult::Service => report.service += 1,
        AdoptResult::Unsafe { .. } => {
            report.unsafe_names += 1;
            report.note_example(Example::Unsafe, &row.file_key);
        }
        AdoptResult::Conflict { .. } => {
            report.conflicts += 1;
            report.note_example(Example::Conflict, &row.file_key);
        }
    }
    Ok(())
}

/// A key from the catalog, safe for a report line: control characters escaped,
/// long values cut.
fn showable(value: &str) -> String {
    const LIMIT: usize = 120;
    let mut out = String::with_capacity(value.len().min(LIMIT) + 2);
    for (index, c) in value.chars().enumerate() {
        if index == LIMIT {
            out.push('…');
            break;
        }
        if c.is_control() {
            out.extend(c.escape_debug());
        } else {
            out.push(c);
        }
    }
    out
}
