//! Pinned files: what `[mounts.<name>] pins = [...]` does at mount, and the
//! `s3drive cache pin | unpin | prefetch` verbs that do the same by hand.
//!
//! A pin is a statement about a file, not about one block of it, so every entry
//! point resolves the path through the mount's own index first: the path
//! becomes a file id plus the revision the cached blocks were minted for. What
//! happens after that is the cache crate's job, through one of three calls:
//!
//! - pin/unpin work on the block directory: no network, no store, no running
//!   mount. `s3drive cache pin photos/2024` on a volume that is not mounted is
//!   a directory walk and a sidecar rewrite.
//! - prefetch needs the bucket, so it opens the store and a cache engine and
//!   fetches the file's blocks under the cache's own prefetch semaphore. The
//!   caller drives it and can cancel it; nothing here starts a thread.
//!
//! The three are deliberately separate. "Keep what I already read" and "go get
//! this" cost different things, and a mount that silently downloaded every
//! pinned path on start-up would be a surprise measured in gigabytes.

use std::path::Path;
use std::sync::Arc;

use s3drive_cache::{
    BlockKey, CacheEngine, PinAction, PinReport, PrefetchReport, pin_file_blocks_in_dir,
};
use s3drive_config::{Config, MountConfig};
use s3drive_core::{FileId, Revision};
use s3drive_fs::{SharedIndex, metadata::storage_revision, shared_index};
use s3drive_metadata::{MetadataDb, NamespaceStore};
use s3drive_namespace::EntryRecord;
use tokio_util::sync::CancellationToken;

use crate::cache::human_bytes;
use crate::engine::{self, Layout};
use crate::error::CliError;

/// A pin list is a hand-written list of paths, so one entry naming a directory
/// is allowed to expand -- but not without a ceiling: a document that pins the
/// volume root should be told "that is everything", not silently walk a million
/// entries at every mount.
const MAX_PIN_FILES: usize = 100_000;

/// The file id a cached block is keyed by. The index id is the identity of the
/// file everywhere else in the workspace; the cache only sees its bytes.
fn file_id(entry: &EntryRecord) -> FileId {
    FileId::from_uuid(entry.id.as_uuid())
}

/// The revision a cached block for this entry would be minted for, or `None`
/// when the object was never written (nothing to pin, nothing to fetch).
fn revision_of(entry: &EntryRecord) -> Result<Option<Revision>, CliError> {
    let revision = storage_revision(&entry.revision)?;
    Ok(revision.etag.is_some().then_some(revision))
}

/// Every file the path names: itself, or every file under it when it is a
/// directory. Resolved against `index`, so a path the mount has never seen is a
/// clear "not in the index yet" instead of an empty pin.
///
/// # Errors
///
/// [`CliError::Message`] for a path the index does not know or cannot resolve,
/// and for a directory with more files than [`MAX_PIN_FILES`].
pub fn resolve_files(
    index: &(impl NamespaceStore + ?Sized),
    path: &str,
) -> Result<Vec<EntryRecord>, CliError> {
    let entry = index.resolve_path_str(path).map_err(|error| {
        CliError::message(format!(
            "{path:?} is not in this mount's index yet ({error}); mount the volume once so the \
             path is known, or check the spelling"
        ))
    })?;
    let mut files = Vec::new();
    if entry.kind.is_file() {
        files.push(entry);
        return Ok(files);
    }
    let mut pending = vec![entry.id];
    while let Some(directory) = pending.pop() {
        let children = index.list_children(directory).map_err(|error| {
            CliError::message(format!("could not list the index under {path:?}: {error}"))
        })?;
        for child in children {
            if child.kind.is_directory() {
                pending.push(child.id);
            } else {
                files.push(child);
            }
            if files.len() > MAX_PIN_FILES {
                return Err(CliError::message(format!(
                    "{path:?} holds more than {MAX_PIN_FILES} files; pin a narrower path"
                )));
            }
        }
    }
    Ok(files)
}

/// The blocks of one file, in index order. Empty when the object has never been
/// written (no etag, so no remote bytes and nothing to fetch).
fn block_keys(entry: &EntryRecord, block_size: u64) -> Result<Vec<BlockKey>, CliError> {
    let Some(revision) = revision_of(entry)? else {
        return Ok(Vec::new());
    };
    let blocks = entry.size.div_ceil(block_size.max(1));
    Ok((0..blocks)
        .map(|index| BlockKey::new(file_id(entry), revision.clone(), index))
        .collect())
}

/// Apply `pins = [...]` for a mount that just came up.
///
/// For each pinned file: warm what is missing (bounded by the cache's own
/// prefetch concurrency) and then pin everything the disk layer holds, so the
/// file stays local across eviction. A file that would push the pinned total
/// past the cache budget is skipped with a notice instead of pushing the cache
/// permanently over its limit -- that is the one decision a person has to make
/// themselves. A cache with no disk layer cannot keep anything at all, so the
/// whole list is refused in one line that names every path.
///
/// Returns the lines the operator should read; empty when nothing is pinned.
pub async fn apply(
    name: &str,
    mount: &MountConfig,
    config: &Config,
    cache: &Arc<CacheEngine>,
    index: &SharedIndex,
    cancel: &CancellationToken,
) -> Vec<String> {
    if mount.pins.is_empty() {
        return Vec::new();
    }
    let budget = config.cache.max_size.as_bytes();
    let block_size = config.cache.block_size.as_bytes();

    // resolve first, with the index lock held only for the lookups: a warm runs
    // on the network and must not block every other metadata call meanwhile
    let resolved = {
        let index = index.lock().await;
        mount
            .pins
            .iter()
            .map(|path| resolve_files(index.as_ref(), path))
            .collect::<Result<Vec<_>, _>>()
    };
    let resolved = match resolved {
        Ok(resolved) => resolved,
        Err(error) => return vec![format!("pins: {error}")],
    };

    // a pin is a promise that bytes stay on disk, and the disk layer is the
    // only place they can stay. A cache that came up without one (an unusable
    // cache root degrades instead of failing the mount) cannot keep any of the
    // list, so the list is turned down once, by name -- not path by path, and
    // not by dropping the lines already collected for the paths before it
    if !cache.l2_available() {
        let listed: Vec<String> = mount.pins.iter().map(|path| format!("{path:?}")).collect();
        return vec![format!(
            "pins: the block cache has no disk layer, so nothing pinned here can be kept ({})",
            listed.join(", ")
        )];
    }

    let mut notices = Vec::new();
    let mut files_pinned = 0usize;
    let mut blocks_pinned = 0usize;
    let mut bytes_pinned = 0u64;
    for (pin, files) in mount.pins.iter().zip(resolved) {
        for entry in files {
            let held = cache.pinned_bytes();
            if held.saturating_add(entry.size) > budget {
                notices.push(format!(
                    "pins: skipped {pin:?} ({}) -- pinned data would go past the {} cache budget",
                    human_bytes(entry.size),
                    human_bytes(budget)
                ));
                continue;
            }
            let keys = match block_keys(&entry, block_size) {
                Ok(keys) => keys,
                Err(error) => {
                    notices.push(format!("pins: {error}"));
                    continue;
                }
            };
            if keys.is_empty() {
                continue;
            }
            cache.prefetch(keys, cancel).await;
            let report = match cache.pin_blocks_of(file_id(&entry)).await {
                Ok(report) => report,
                Err(error) => {
                    notices.push(format!("pins: {pin:?} could not be pinned: {error}"));
                    continue;
                }
            };
            if report.matched_anything() {
                files_pinned += 1;
                blocks_pinned += report.blocks;
                bytes_pinned += report.bytes;
            }
        }
    }
    if files_pinned > 0 {
        notices.push(format!(
            "pins: {files_pinned} {} in {name}, {blocks_pinned} {} ({}) kept in the cache",
            plural(files_pinned, "file", "files"),
            plural(blocks_pinned, "block", "blocks"),
            human_bytes(bytes_pinned)
        ));
    }
    notices
}

/// `s3drive cache pin` / `unpin`: flip the flag on the blocks of one path,
/// straight on the directory. No engine is opened, so this also works when the
/// volume is not mounted -- which is the moment a person has time for it.
///
/// Returns the report text and whether the goal was reached: a pin that found
/// no cached block did not keep anything, while an unpin that found nothing had
/// nothing to undo and is done.
///
/// # Errors
///
/// [`CliError`] when the mount's index is missing or unreadable, when the path
/// is not in it, or when the cache directory refuses the write.
pub fn offline(
    name: &str,
    mount: &MountConfig,
    layout: &Layout,
    cache_root: &Path,
    path: &str,
    action: PinAction,
) -> Result<(String, bool), CliError> {
    let mode = engine::namespace_mode(name, mount)?;
    let index_path = layout.index(name);
    let index = MetadataDb::open_read_only(&index_path, mode).map_err(|error| {
        CliError::message(format!(
            "could not read the index for {name} ({}): {error}; mount the volume once so the \
             path is known",
            index_path.display()
        ))
    })?;
    let files = resolve_files(&index, path)?;
    let ids: Vec<FileId> = files.iter().map(file_id).collect();
    let root = cache_root.join(name);
    let report = pin_file_blocks_in_dir(&root, action, &ids)?;
    let complete = match action {
        PinAction::Pin => report.blocks > 0,
        PinAction::Unpin => true,
    };
    Ok((
        offline_text(name, path, files.len(), &report, action),
        complete,
    ))
}

fn offline_text(
    name: &str,
    path: &str,
    files: usize,
    report: &PinReport,
    action: PinAction,
) -> String {
    let verb = match action {
        PinAction::Pin => "pinned",
        PinAction::Unpin => "unpinned",
    };
    let mut out = format!(
        "{verb} {path:?} in {name}: {} {}, {} {} ({}) matched\n",
        files,
        plural(files, "file", "files"),
        report.blocks,
        plural(report.blocks, "block", "blocks"),
        human_bytes(report.bytes)
    );
    match action {
        PinAction::Pin => {
            if report.changed > 0 {
                out.push_str(&format!(
                    "  {} {} held, {} already pinned\n",
                    report.changed,
                    plural(report.changed, "block", "blocks"),
                    report.unchanged
                ));
            }
            if report.skipped_dirty > 0 {
                out.push_str(&format!(
                    "  {} dirty {} left alone (staged bytes are protected already)\n",
                    report.skipped_dirty,
                    plural(report.skipped_dirty, "block", "blocks")
                ));
            }
            if report.blocks == 0 {
                out.push_str(
                    "  no cached blocks yet: read the file once or run \
                     `s3drive cache prefetch` first\n",
                );
            }
        }
        PinAction::Unpin => {
            if report.changed > 0 {
                out.push_str(&format!(
                    "  {} {} handed back to eviction, {} were not pinned\n",
                    report.changed,
                    plural(report.changed, "block", "blocks"),
                    report.unchanged
                ));
            } else {
                out.push_str("  nothing was pinned\n");
            }
        }
    }
    out
}

/// `s3drive cache prefetch`: fetch the blocks of one path into the cache,
/// through the same engine and fetcher a mount would use.
///
/// Returns the report text and whether every block was fetched. Cancellation is
/// not an error: whatever was warmed stays warmed, and the caller's exit code
/// says the run did not finish its list.
///
/// # Errors
///
/// [`CliError`] when the index, the store or the cache cannot be opened, or the
/// path is not in the index.
pub async fn prefetch(
    name: &str,
    mount: &MountConfig,
    config: &Config,
    layout: &Layout,
    path: &str,
    cancel: &CancellationToken,
) -> Result<(String, bool), CliError> {
    let mode = engine::namespace_mode(name, mount)?;
    let index_path = layout.index(name);
    let index = MetadataDb::open_read_only(&index_path, mode).map_err(|error| {
        CliError::message(format!(
            "could not read the index for {name} ({}): {error}; mount the volume once so the \
             path is known",
            index_path.display()
        ))
    })?;
    let files = resolve_files(&index, path)?;
    let block_size = config.cache.block_size.as_bytes();

    let index = shared_index(index);
    let store = engine::open_store(name, mount, config)?;
    let cache = engine::open_cache(name, config, mount.cache_mode, index, store).await?;

    let mut out = String::new();
    let mut complete = true;
    let mut fetched = 0usize;
    let mut already = 0usize;
    let mut failed = 0usize;
    let mut bytes = 0u64;
    for entry in &files {
        let keys = block_keys(entry, block_size)?;
        if keys.is_empty() {
            out.push_str(&format!(
                "{}: nothing to fetch (the object has never been written)\n",
                entry.name
            ));
            continue;
        }
        let report: PrefetchReport = cache.prefetch(keys, cancel).await;
        if report.failed > 0 || report.cancelled {
            complete = false;
        }
        fetched += report.fetched_from_network;
        already += report.already_cached;
        failed += report.failed;
        bytes += report.fetched_bytes;
        out.push_str(&format!(
            "{}: {} {} fetched ({}), {} already cached\n",
            entry.name,
            report.fetched_from_network,
            plural(report.fetched_from_network, "block", "blocks"),
            human_bytes(report.fetched_bytes),
            report.already_cached
        ));
        if report.cancelled {
            out.push_str("  cancelled: whatever was fetched stays cached\n");
        }
    }
    out.push_str(&format!(
        "{path:?} in {name}: {fetched} {} ({}) fetched, {already} already cached, {failed} failed\n",
        plural(fetched, "block", "blocks"),
        human_bytes(bytes)
    ));
    Ok((out, complete))
}

fn plural<'a>(count: usize, one: &'a str, many: &'a str) -> &'a str {
    if count == 1 { one } else { many }
}

#[cfg(test)]
mod tests;
