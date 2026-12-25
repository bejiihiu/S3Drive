//! Discovery: import what a bucket already holds into the local index.
//!
//! A mount starts with an empty index, so a bucket somebody else filled looks
//! like an empty drive. This module walks the bucket and imports the tree:
//! one listing per directory prefix (`delimiter = "/"`), a bounded number of
//! listings in flight, every page imported before the next one is asked for.
//!
//! - **native mounts** get entries: files with their real size, etag and the
//!   bucket's `LastModified`, directories from the key prefixes. A key Windows
//!   cannot represent is *counted*, never renamed — the same rule the rest of
//!   the namespace layer follows.
//! - **managed mounts** get a report and no entries: keys there do not encode
//!   paths, so the walk only says how much of the bucket is the service's own
//!   (`.s3drive/…`) and how much is foreign. [`crate::restore()`] is how a
//!   managed tree comes back.
//!
//! Re-running is safe and cheap-ish: every name is looked up before it is
//! created, so a second pass imports nothing it already has and counts it as
//! already known. Existing entries are never rewritten — a rebuild answers
//! "what does the index not know yet", not "what changed since".
//!
//! Cancellation is checked between pages, so `--rebuild-index` on a huge
//! bucket stops when the operator loses patience, and the report says it was
//! cut short.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::SystemTime;

use s3drive_core::{ListPageOutcome, ObjectMetadata};
use s3drive_metadata::NamespaceStore;
use s3drive_namespace::{EntryId, MappingError, NamespaceMapper, NamespaceMode, Revision};
use s3drive_storage::objects::MAX_LIST_KEYS;
use s3drive_storage::{ListRequest, ObjectStore};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::error::{CatalogError, Result};

/// How many unusable key names a report keeps as examples.
const UNSAFE_EXAMPLES: usize = 5;

/// Where a rebuild sends its running numbers (the CLI prints them, a test
/// counts them).
pub type ProgressSink = Box<dyn Fn(&RebuildProgress) + Send + Sync>;

/// Knobs for one rebuild.
pub struct RebuildOptions {
    /// Keys per listing request (1..=[`MAX_LIST_KEYS`]).
    pub page_size: u32,
    /// Listings allowed on the wire at once.
    pub concurrency: usize,
    /// Report progress every this many pages (0 disables the sink).
    pub progress_every_pages: u64,
    /// Called from the importing loop, never from a worker.
    pub progress: Option<ProgressSink>,
}

impl RebuildOptions {
    /// Provider page size, four listings in flight, progress every 25 pages.
    #[must_use]
    pub fn new() -> Self {
        Self {
            page_size: MAX_LIST_KEYS,
            concurrency: 4,
            progress_every_pages: 25,
            progress: None,
        }
    }

    /// Ask for a smaller or larger listing page.
    #[must_use]
    pub fn with_page_size(mut self, page_size: u32) -> Self {
        self.page_size = page_size.clamp(1, MAX_LIST_KEYS);
        self
    }

    /// Bound how many listings are in flight at once (`0` becomes 1).
    #[must_use]
    pub fn with_concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency.max(1);
        self
    }

    /// Receive a line's worth of numbers every `pages` pages.
    #[must_use]
    pub fn with_progress(
        mut self,
        pages: u64,
        sink: impl Fn(&RebuildProgress) + Send + Sync + 'static,
    ) -> Self {
        self.progress_every_pages = pages;
        self.progress = Some(Box::new(sink));
        self
    }
}

impl Default for RebuildOptions {
    fn default() -> Self {
        Self::new()
    }
}

/// What one page of an in-flight pass looks like, for a progress line.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RebuildProgress {
    /// Listing pages read so far.
    pub pages: u64,
    /// Keys read so far.
    pub objects: u64,
    /// Files imported so far.
    pub files: u64,
    /// Directories imported so far.
    pub dirs: u64,
}

/// What one rebuild did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RebuildReport {
    /// Listing pages read.
    pub pages: u64,
    /// Keys read (files and directory placeholders).
    pub objects: u64,
    /// Files imported into the index.
    pub files: u64,
    /// Directories imported into the index.
    pub dirs: u64,
    /// Names the index already knew.
    pub already_known: u64,
    /// Service objects (`<prefix>/…`), skipped in a managed walk.
    pub service: u64,
    /// Non-service objects in a managed bucket: foreign, never imported.
    pub foreign: u64,
    /// Keys Windows cannot represent, skipped by name.
    pub unsafe_names: u64,
    /// Up to `UNSAFE_EXAMPLES` of those keys, for the report.
    pub unsafe_examples: Vec<String>,
    /// True when the pass stopped early because the token tripped.
    pub cancelled: bool,
}

impl RebuildReport {
    /// A one-line summary for a terminal.
    #[must_use]
    pub fn render(&self) -> String {
        let mut line = format!(
            "indexed {} on {}: {} and {} added, {} already known",
            crate::count(self.objects, "object", "objects"),
            crate::count(self.pages, "page", "pages"),
            crate::count(self.files, "file", "files"),
            crate::count(self.dirs, "directory", "directories"),
            self.already_known
        );
        if self.service > 0 || self.foreign > 0 {
            line.push_str(&format!(
                "; {} skipped, {} left alone",
                crate::count(self.service, "service object", "service objects"),
                crate::count(self.foreign, "foreign object", "foreign objects")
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
}

/// One directory prefix being listed.
#[derive(Clone, Debug)]
struct Cursor {
    prefix: String,
    token: Option<String>,
    dir_id: EntryId,
}

/// One answer from a worker: the cursor it served and the page it got.
struct Page {
    cursor: Cursor,
    done: ListPageOutcome,
}

/// Import what the bucket holds into `index`.
///
/// # Errors
///
/// storage failures (the caller decides whether to mount anyway), index
/// failures on a name this build cannot store, and the caller's cancellation.
pub async fn rebuild(
    index: &mut dyn NamespaceStore,
    store: Arc<dyn ObjectStore>,
    mode: &NamespaceMode,
    options: RebuildOptions,
    cancel: CancellationToken,
) -> Result<RebuildReport> {
    let mapper = Arc::new(NamespaceMapper::from_mode(mode));
    let managed = mode.is_managed();
    let root_prefix = match mode {
        NamespaceMode::Native(config) => config.prefix().to_owned(),
        // the whole bucket: a managed report is about what is in it, and
        // telling a service object from a foreign one needs both seen
        NamespaceMode::Managed(_) => String::new(),
    };

    let mut report = RebuildReport::default();
    let now = SystemTime::now();
    let mut pending: VecDeque<Cursor> = VecDeque::new();
    pending.push_back(Cursor {
        prefix: root_prefix,
        token: None,
        dir_id: index.root_id(),
    });

    let concurrency = options.concurrency.max(1);
    let mut workers: JoinSet<Result<Page>> = JoinSet::new();
    let mut last_progress = 0u64;

    while !pending.is_empty() || !workers.is_empty() {
        while workers.len() < concurrency && !pending.is_empty() && !cancel.is_cancelled() {
            let Some(cursor) = pending.pop_front() else {
                break;
            };
            workers.spawn(one_page(
                Arc::clone(&store),
                cursor,
                options.page_size,
                cancel.clone(),
            ));
        }

        let Some(joined) = workers.join_next().await else {
            break;
        };
        let page = match joined {
            Ok(Ok(page)) => page,
            Ok(Err(error)) => {
                workers.abort_all();
                return Err(error);
            }
            Err(join) => {
                workers.abort_all();
                return Err(CatalogError::Worker(join.to_string()));
            }
        };

        report.pages += 1;
        report.objects += page.done.entries.len() as u64;
        for prefix in &page.done.common_prefixes {
            if managed {
                // nothing is imported in a managed walk, but a prefix still
                // has to be descended into: the report counts objects, and the
                // objects live one level down
                pending.push_back(Cursor {
                    prefix: prefix.clone(),
                    token: None,
                    dir_id: page.cursor.dir_id,
                });
                continue;
            }
            match mapper.key_to_path(prefix) {
                Ok(path) => {
                    let Some(name) = path.file_name() else {
                        continue;
                    };
                    match import_dir(index, page.cursor.dir_id, name, now)? {
                        Import::Created(id) => {
                            report.dirs += 1;
                            pending.push_back(Cursor {
                                prefix: prefix.clone(),
                                token: None,
                                dir_id: id,
                            });
                        }
                        Import::Known(id) => {
                            report.already_known += 1;
                            pending.push_back(Cursor {
                                prefix: prefix.clone(),
                                token: None,
                                dir_id: id,
                            });
                        }
                    }
                }
                Err(error) => {
                    classify_skip(&mut report, &error, prefix);
                }
            }
        }

        for object in &page.done.entries {
            if managed {
                classify_skip(
                    &mut report,
                    &foreign(&object.key, &mapper),
                    object.key.as_str(),
                );
                continue;
            }
            import_object(index, page.cursor.dir_id, object, &mapper, &mut report, now)?;
        }

        if let Some(token) = page.done.next_continuation_token
            && page.done.is_truncated
        {
            if page.cursor.token.as_deref() == Some(token.as_str()) {
                workers.abort_all();
                return Err(CatalogError::StuckListing {
                    prefix: page.cursor.prefix,
                });
            }
            pending.push_back(Cursor {
                prefix: page.cursor.prefix,
                token: Some(token),
                dir_id: page.cursor.dir_id,
            });
        }

        if cancel.is_cancelled() {
            break;
        }
        if options.progress_every_pages > 0
            && report.pages.saturating_sub(last_progress) >= options.progress_every_pages
            && let Some(sink) = options.progress.as_ref()
        {
            last_progress = report.pages;
            sink(&RebuildProgress {
                pages: report.pages,
                objects: report.objects,
                files: report.files,
                dirs: report.dirs,
            });
        }
    }

    if cancel.is_cancelled() {
        report.cancelled = true;
        workers.abort_all();
    }
    Ok(report)
}

/// What importing one name did.
enum Import {
    Created(EntryId),
    Known(EntryId),
}

fn import_dir(
    index: &mut dyn NamespaceStore,
    parent_id: EntryId,
    name: &str,
    now: SystemTime,
) -> Result<Import> {
    match index.lookup_child(parent_id, name) {
        Ok(Some(existing)) => Ok(Import::Known(existing.id)),
        Ok(None) => match index.create_dir(parent_id, name, now) {
            Ok(created) => Ok(Import::Created(created.id)),
            Err(error) => Err(error.into()),
        },
        Err(error) => Err(error.into()),
    }
}

/// Import one listed object: a file, or (should a provider answer with a
/// trailing-slash key) a directory placeholder.
fn import_object(
    index: &mut dyn NamespaceStore,
    dir_id: EntryId,
    object: &ObjectMetadata,
    mapper: &NamespaceMapper,
    report: &mut RebuildReport,
    now: SystemTime,
) -> Result<()> {
    let path = match mapper.key_to_path(object.key.as_str()) {
        Ok(path) => path,
        Err(error) => {
            classify_skip(report, &error, object.key.as_str());
            return Ok(());
        }
    };
    let Some(name) = path.file_name() else {
        return Ok(());
    };
    let is_directory = object.key.as_str().ends_with('/');

    let existing = index
        .lookup_child(dir_id, name)
        .map_err(CatalogError::from)?;
    if existing.is_some() {
        report.already_known += 1;
        return Ok(());
    }

    if is_directory {
        index.create_dir(dir_id, name, now)?;
        report.dirs += 1;
        return Ok(());
    }

    let revision = Revision::new(
        object
            .revision
            .etag
            .as_ref()
            .map(s3drive_core::Etag::as_str),
        object.revision.version_id.as_deref(),
    );
    let created = index.create_file(dir_id, name, object.size, revision, now)?;
    report.files += 1;
    if let Some(at) = object.last_modified {
        // the bucket's own time, adopted instead of ours: a file written by
        // somebody else last year must not claim it arrived today
        index.set_times(created.id, Some(at), Some(at), Some(at))?;
    }
    Ok(())
}

/// Managed mode has nothing to import: every key is either the service's or
/// foreign. This turns "nothing to map" into the right counter.
fn foreign(key: &str, mapper: &NamespaceMapper) -> MappingError {
    match mapper.key_to_path(key) {
        Err(error) => error,
        // managed never maps a key back to a path; a build that changed that
        // would have to be re-read here, so refuse loudly instead of guessing
        Ok(path) => MappingError::InvalidServiceKey {
            key: key.to_owned(),
            reason: format!("mapped to {path:?} in a managed mount"),
        },
    }
}

fn classify_skip(report: &mut RebuildReport, error: &MappingError, key: &str) {
    match error {
        MappingError::ServiceKey { .. } => report.service += 1,
        MappingError::NotManagedKey { .. } => report.foreign += 1,
        MappingError::KeyOutsidePrefix { .. } => report.foreign += 1,
        MappingError::Validation(_) | MappingError::KeyTooLong { .. } | MappingError::EmptyKey => {
            report.unsafe_names += 1;
            if report.unsafe_examples.len() < UNSAFE_EXAMPLES {
                report.unsafe_examples.push(key.to_owned());
            }
        }
        MappingError::ReservedServicePath { .. } | MappingError::InvalidServiceKey { .. } => {
            report.foreign += 1;
        }
    }
}

/// Ask for one page of one directory prefix.
async fn one_page(
    store: Arc<dyn ObjectStore>,
    cursor: Cursor,
    page_size: u32,
    cancel: CancellationToken,
) -> Result<Page> {
    if cancel.is_cancelled() {
        return Err(CatalogError::Cancelled);
    }
    let mut request = ListRequest::new(cursor.prefix.clone());
    request.delimiter = Some("/".to_owned());
    request.max_keys = page_size;
    request.continuation_token = cursor.token.clone();
    request.validate()?;
    let done = store.list_page(request, cancel).await?;
    Ok(Page { cursor, done })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn options_are_clamped_to_what_a_provider_accepts() {
        let options = RebuildOptions::new().with_page_size(0).with_concurrency(0);
        assert_eq!(options.page_size, 1);
        assert_eq!(options.concurrency, 1);
        let big = RebuildOptions::new().with_page_size(u32::MAX);
        assert_eq!(big.page_size, MAX_LIST_KEYS);
    }

    #[test]
    fn a_report_says_what_it_skipped() {
        let report = RebuildReport {
            pages: 2,
            objects: 7,
            files: 5,
            dirs: 2,
            already_known: 0,
            service: 1,
            foreign: 1,
            unsafe_names: 1,
            unsafe_examples: vec!["a/CON.txt".to_owned()],
            cancelled: false,
        };
        let line = report.render();
        assert!(line.contains("7 objects on 2 pages"), "{line}");
        assert!(line.contains("1 service object skipped"), "{line}");
        assert!(line.contains("1 foreign object left alone"), "{line}");
        assert!(line.contains("unrepresentable on Windows"), "{line}");
        assert!(line.contains("a/CON.txt"), "{line}");
        let cut = RebuildReport {
            cancelled: true,
            ..RebuildReport::default()
        };
        assert!(cut.render().contains("stopped early"), "{cut:?}");
    }
}
