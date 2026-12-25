//! The pool's namespace index, rebuilt from the pool catalog.
//!
//! ## why this exists
//!
//! A pool mount lists its tree from its own index (`mounts/<pool>/index.db`),
//! and a managed entry names its data object by entry id
//! (`<service prefix>/data/<entry id>`). The pool catalog, on the other hand,
//! knows objects by their **key** — and an object that came from
//! `pool import`, an attached bucket, another host's mount or a restored
//! snapshot keeps the member's key (`photos/a.jpg`), not an id-shaped one.
//! Without a bridge those objects are in the catalog, counted by the ledger and
//! checked by `pool verify`, yet invisible in `S:\`.
//!
//! The bridge is adoption: an index entry created for a key that already exists,
//! with `entries.object_key` holding that exact key instead of the id-derived
//! one. It is the overlay the fs layer already expects — every read, write,
//! rename, delete and revalidate resolves an entry through its stored
//! `object_key`, so nothing above or below needed a second path-to-key rule.
//! Creation through the mount is untouched: a file the volume writes still gets
//! `.s3drive/data/<entry id>`, and a managed rename still rewrites names only.
//!
//! ## What a pass may and may not do
//!
//! - **Idempotent.** A path already bound to the same key counts as known and
//!   is left alone; a second pass over an unchanged catalog adopts nothing.
//! - **Never overwrites.** A path the index already holds — bound to a different
//!   key, or held by a file where the key wants a directory (or the reverse) —
//!   is a counted conflict, not a replacement. Two objects cannot share one
//!   Windows name; the operator picks.
//! - **Bounded.** Live rows are read in keyset pages (`key > last`, `LIMIT
//!   batch`), so memory is one page, never the whole catalog.
//! - **Cancellable.** The pass checks the token before each page and each row;
//!   what it adopted stays, and the next pass continues from zero because every
//!   adopted path is now known.
//! - **Honest about names.** A key Windows cannot represent (`CON.txt`, a
//!   backslash, an empty segment) is counted and never received a mangled name;
//!   a key under the managed service prefix is the pool's own layout, not a
//!   user file, and is counted separately.

use std::time::{Duration, SystemTime};

use rusqlite::{Connection, params};
use s3drive_core::ObjectKey;
use s3drive_metadata::NamespaceStore;
use s3drive_namespace::{EntryId, EntryKind, EntryState, LogicalPath, NamespaceMode, Revision};

use crate::error::{CatalogError, Result};
use crate::federation::{ObjectRow, PoolCatalog};

/// How many examples of a conflict or an unusable key a report keeps.
const EXAMPLES: usize = 10;

/// How many objects one catalog read returns when the caller states no batch.
const DEFAULT_BATCH: usize = 500;

/// One catalog object as the index needs it: its key, size, revision and times.
///
/// Built from an [`ObjectRow`] by a reload pass, or from an
/// `ImportedEntry` by an import sink; the two callers hand the same facts.
#[derive(Debug, Clone, Copy)]
pub struct CatalogObject<'a> {
    /// The pool catalog's object key — what the fs layer addresses.
    pub key: &'a str,
    /// Logical size in bytes.
    pub size: u64,
    /// Pool revision; `"p<version>"` is the etag the index stores.
    pub version: u64,
    /// Creation time, ms since the unix epoch.
    pub created_at_ms: u64,
    /// Last modification time, ms since the unix epoch.
    pub modified_at_ms: u64,
}

impl<'a> CatalogObject<'a> {
    /// The object a catalog row describes.
    #[must_use]
    pub fn of_row(row: &'a ObjectRow) -> Self {
        Self {
            key: &row.key,
            size: row.size,
            version: row.version,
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
    /// The path already exists bound to the same key.
    Known,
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
/// The path is the key split on `/`: every parent segment must resolve to an
/// active directory (created when missing), and the leaf becomes an adopted
/// file entry whose `object_key` is the key itself. An existing entry at the
/// path is never replaced: the same key is [`AdoptResult::Known`], anything
/// else is [`AdoptResult::Conflict`].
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
    let segments: Vec<String> = object.key.split('/').map(str::to_owned).collect();
    let path = match LogicalPath::from_segments(segments.clone()) {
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

    match index.lookup_child(parent, name)? {
        Some(existing) if existing.kind == EntryKind::File && existing.object_key == object.key => {
            return Ok(outcome(AdoptResult::Known, dirs_created));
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

    let revision = Revision {
        etag: Some(format!("p{}", object.version)),
        version_id: None,
    };
    let entry = index.adopt_file(parent, name, object.size, revision, object.key, now)?;
    let created = system_time(object.created_at_ms).unwrap_or(now);
    let modified = system_time(object.modified_at_ms).unwrap_or(now);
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
    /// Live rows per catalog read (at least 1). Bounds memory, not a
    /// transaction: every adopted entry commits on its own.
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
        self.batch = batch.max(1);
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
    /// Live catalog objects seen.
    pub objects: u64,
    /// Files adopted into the index.
    pub files: u64,
    /// Directories created for them.
    pub dirs: u64,
    /// Paths already bound to the same key.
    pub already_known: u64,
    /// Paths left alone because another entry holds them.
    pub conflicts: u64,
    /// Up to [`EXAMPLES`] of those keys, escaped and shortened.
    pub conflict_examples: Vec<String>,
    /// Keys under the managed service prefix, skipped as the pool's own layout.
    pub service: u64,
    /// Keys Windows (or the key rules) cannot represent, skipped.
    pub unsafe_names: u64,
    /// Up to [`EXAMPLES`] of those keys, escaped and shortened.
    pub unsafe_examples: Vec<String>,
    /// The pass stopped early because the token tripped.
    pub cancelled: bool,
}

impl PoolRebuildReport {
    /// A one-line summary for a terminal.
    #[must_use]
    pub fn render(&self) -> String {
        let mut line = format!(
            "indexed {} from the pool catalog: {} adopted, {} created, {} already bound, {} left \
             alone",
            crate::count(self.objects, "object", "objects"),
            crate::count(self.files, "file", "files"),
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

/// Rebuild a pool's namespace index from its catalog.
///
/// Walks the catalog's live objects in key order, one bounded page at a time,
/// and calls [`adopt_object`] for each — so an object the pool adopted, attached
/// or restored becomes a file the mounted volume lists, without moving a byte.
/// A path the index already holds for something else is never overwritten; it
/// is a counted conflict.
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
    if !mode.is_managed() {
        return Err(CatalogError::NotManaged);
    }
    let batch = options.batch.max(1);
    let mut report = PoolRebuildReport::default();
    let mut last = String::new();

    loop {
        if cancel.is_cancelled() {
            report.cancelled = true;
            break;
        }
        let page = catalog.read(|conn| live_rows_after(conn, &last, batch))?;
        if page.is_empty() {
            break;
        }
        for row in &page {
            if cancel.is_cancelled() {
                report.cancelled = true;
                break;
            }
            let adopted = adopt_object(index, mode, &CatalogObject::of_row(row), now)?;
            report.objects += 1;
            report.dirs += adopted.dirs_created as u64;
            match adopted.result {
                AdoptResult::Adopted => report.files += 1,
                AdoptResult::Known => report.already_known += 1,
                AdoptResult::Service => report.service += 1,
                AdoptResult::Unsafe { .. } => {
                    report.unsafe_names += 1;
                    report.note_example(Example::Unsafe, &row.key);
                }
                AdoptResult::Conflict { .. } => {
                    report.conflicts += 1;
                    report.note_example(Example::Conflict, &row.key);
                }
            }
            last = row.key.clone();
        }
        if report.cancelled {
            break;
        }
        if let Some(sink) = options.progress.as_ref() {
            sink(&report.progress());
        }
        if page.len() < batch {
            break;
        }
    }
    Ok(report)
}

/// One keyset page of live rows, after `after`.
fn live_rows_after(
    conn: &Connection,
    after: &str,
    batch: usize,
) -> crate::federation::Result<Vec<ObjectRow>> {
    let limit = i64::try_from(batch).unwrap_or(i64::MAX);
    let mut statement = conn.prepare(
        "SELECT key, size, version, checksum, content_type, created_at_ms, modified_at_ms, \
                state, deleted_at_ms, copies_expected, origin \
           FROM objects WHERE state = 'live' AND key > ?1 ORDER BY key LIMIT ?2",
    )?;
    let mut rows = statement.query(params![after, limit])?;
    let mut out = Vec::with_capacity(batch.min(1024));
    while let Some(row) = rows.next()? {
        out.push(ObjectRow::from_row(row)?);
    }
    Ok(out)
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
