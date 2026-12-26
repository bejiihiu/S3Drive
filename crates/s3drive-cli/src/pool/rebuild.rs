//! `s3drive pool rebuild-index <name>`: adopt `chunk_files` live rows into the
//! mount index and refresh their size and revision.
//!
//! Managed keys (`s3drive/data/<entry id>`) already have an index entry; their
//! size and revision (`c<generation>-<sha16>`) are refreshed from the chunk
//! catalog. Foreign keys (`foreign/<member>/<original key>`) are adopted at the
//! original path through the existing pool-index adoption rules (never
//! overwriting a path another key holds), then their revision and size are set
//! to the chunk catalog's. A key that cannot become a Windows path or lands in a
//! taken name is counted, never mangled.
//!
//! Nothing here moves bytes or touches the bucket. The `pool_index` module still
//! reads the old `objects` table for its own reload pass; this verb goes
//! straight to `chunk_files` and leaves the module's T38 rework to move the
//! shared mapping there.

use std::sync::PoisonError;
use std::time::SystemTime;

use s3drive_catalog::pool::files::{FileListQuery, list_live_files};
use s3drive_catalog::pool::model::FileState;
use s3drive_catalog::pool::{FileRow, file_revision};
use s3drive_core::ObjectKey;
use s3drive_metadata::{MetadataDb, NamespaceStore};
use s3drive_namespace::{EntryId, EntryKind, EntryState, LogicalPath, NamespaceMode, Revision};

use super::command::RebuildIndexArgs;
use super::error::PoolError;
use super::{Context, Report, bytes_of, load_document, pool_of};
use crate::engine::Layout;
use crate::error::CliError;

const PAGE: usize = 500;

/// `pool rebuild-index <name>`.
pub(crate) fn run(context: &Context, args: &RebuildIndexArgs) -> Result<Report, CliError> {
    let config = load_document(context)?;
    let document = pool_of(&config, context, Some(&args.name))?;
    let layout = Layout::under(context.data_dir.clone());
    let catalog_path = context.catalog_path(&document.name);
    if !catalog_path.is_file() {
        return Err(CliError::message(format!(
            "there is no pool catalog at {}; nothing has mounted {:?} on this machine, so there is \
             no chunk catalog to adopt",
            catalog_path.display(),
            document.name
        )));
    }
    let catalog = crate::engine::pool::open_catalog(&catalog_path, &document.name, context.now_ms)
        .map_err(|error| match error {
            crate::engine::pool::AssemblyError::Document(text) => {
                CliError::Pool(PoolError::Document(text))
            }
            crate::engine::pool::AssemblyError::Refused(text) => {
                CliError::Pool(PoolError::ChunkRefusal(text))
            }
            crate::engine::pool::AssemblyError::Unavailable(text) => CliError::message(text),
        })?;
    let managed = crate::engine::pool::pool_namespace()?;
    let data_prefix = managed.data_prefix();
    let mode = NamespaceMode::Managed(managed);
    let index_path = layout.index(&document.name);
    let mount_dir = layout.mount_dir(&document.name);
    std::fs::create_dir_all(&mount_dir)?;
    let now = SystemTime::now();
    let mut index = MetadataDb::open(&index_path, mode.clone(), now)?;

    let mut counts = Counts::default();
    let mut after: Option<String> = None;
    loop {
        let page = {
            let guard = catalog.lock().unwrap_or_else(PoisonError::into_inner);
            guard
                .read_with(|conn| {
                    list_live_files(
                        conn,
                        &FileListQuery {
                            prefix: "",
                            delimiter: None,
                            after_key: after.as_deref(),
                            max_keys: PAGE,
                        },
                    )
                })
                .map_err(|error| CliError::integrity(format!("the pool catalog: {error}")))
        }?;
        if page.entries.is_empty() {
            break;
        }
        for row in &page.entries {
            counts.objects += 1;
            adopt_row(
                &mut index,
                &mode,
                data_prefix.as_str(),
                row,
                now,
                &mut counts,
            )?;
        }
        if !page.is_truncated {
            break;
        }
        after = page.next_after;
    }
    Ok(Report::done(render(&document.name, &counts, &index_path)))
}

#[derive(Debug, Default)]
struct Counts {
    objects: u64,
    adopted: u64,
    refreshed: u64,
    known: u64,
    conflicts: u64,
    unsafe_names: u64,
    service: u64,
    missing_entries: u64,
    uncommitted: u64,
    bytes: u64,
}

fn adopt_row(
    index: &mut MetadataDb,
    mode: &NamespaceMode,
    data_prefix: &str,
    row: &FileRow,
    now: SystemTime,
    counts: &mut Counts,
) -> Result<(), CliError> {
    if row.state != FileState::Live {
        return Ok(());
    }
    let (Some(sha), true) = (row.manifest_sha256.as_deref(), row.generation >= 1) else {
        counts.uncommitted += 1;
        return Ok(());
    };
    let revision = file_revision(row.generation, sha)
        .map_err(|error| CliError::integrity(format!("file {}: {error}", row.file_key)))?;
    counts.bytes = counts.bytes.saturating_add(row.size);
    let revision = Revision {
        etag: Some(revision),
        version_id: None,
    };
    if let Some(raw_id) = row.file_key.strip_prefix(data_prefix)
        && let Ok(id) = raw_id.parse::<EntryId>()
    {
        match index
            .get_entry(id)
            .map_err(|error| CliError::message(format!("the mount index: {error}")))?
        {
            Some(_) => {
                index
                    .update_file(id, row.size, revision, now)
                    .map_err(|error| {
                        CliError::message(format!(
                            "the mount index could not refresh {raw_id}: {error}"
                        ))
                    })?;
                counts.refreshed += 1;
            }
            None => counts.missing_entries += 1,
        }
        return Ok(());
    }
    // foreign key: adopt at its logical path (foreign/<member>/<key> -> <key>,
    // the contract design §5.9 names), keeping the chunk file key as the entry's
    // object_key so the fs resolves it through chunk_files
    if managed_is_service_key(mode, &row.file_key) {
        counts.service += 1;
        return Ok(());
    }
    if ObjectKey::new(row.file_key.clone()).is_err() {
        counts.unsafe_names += 1;
        return Ok(());
    }
    let path_text = foreign_path(&row.file_key);
    let segments: Vec<String> = path_text.split('/').map(str::to_owned).collect();
    let Ok(path) = LogicalPath::from_segments(segments) else {
        counts.unsafe_names += 1;
        return Ok(());
    };
    let Some((name, parents)) = path.segments().split_last() else {
        counts.unsafe_names += 1;
        return Ok(());
    };
    let mut parent = index.root_id();
    for segment in parents {
        match index
            .lookup_child(parent, segment)
            .map_err(|error| CliError::message(format!("the mount index: {error}")))?
        {
            Some(child)
                if child.kind == EntryKind::Directory && child.state == EntryState::Active =>
            {
                parent = child.id;
            }
            Some(child) if child.kind == EntryKind::Directory => {
                counts.conflicts += 1;
                return Ok(());
            }
            Some(_) => {
                counts.conflicts += 1;
                return Ok(());
            }
            None => {
                let created = index
                    .create_dir(parent, segment, now)
                    .map_err(|error| CliError::message(format!("the mount index: {error}")))?;
                parent = created.id;
            }
        }
    }
    match index
        .lookup_child(parent, name)
        .map_err(|error| CliError::message(format!("the mount index: {error}")))?
    {
        Some(existing)
            if existing.kind == EntryKind::File && existing.object_key == row.file_key =>
        {
            index
                .update_file(existing.id, row.size, revision, now)
                .map_err(|error| {
                    CliError::message(format!(
                        "the mount index could not refresh the entry: {error}"
                    ))
                })?;
            counts.known += 1;
        }
        Some(existing) if existing.kind == EntryKind::File => {
            counts.conflicts += 1;
            let _ = existing;
        }
        Some(_) => counts.conflicts += 1,
        None => {
            let entry = index
                .adopt_file(parent, name, row.size, revision, &row.file_key, now)
                .map_err(|error| {
                    CliError::message(format!(
                        "the mount index could not adopt {path_text:?}: {error}"
                    ))
                })?;
            let _ = entry;
            counts.adopted += 1;
        }
    }
    Ok(())
}

fn managed_is_service_key(mode: &NamespaceMode, key: &str) -> bool {
    match mode {
        NamespaceMode::Managed(managed) => managed.is_service_key(key),
        NamespaceMode::Native(_) => false,
    }
}

/// `foreign/<member>/<key>` -> `<key>`; anything else keeps the key as is.
fn foreign_path(file_key: &str) -> &str {
    if let Some(rest) = file_key.strip_prefix("foreign/")
        && let Some((_, key)) = rest.split_once('/')
        && !key.is_empty()
    {
        return key;
    }
    file_key
}

fn render(pool: &str, counts: &Counts, index_path: &std::path::Path) -> String {
    let mut text = format!(
        "pool:      {pool}\nindex:     {}\nobjects:   {} live chunk file(s) ({})\n",
        index_path.display(),
        counts.objects,
        bytes_of(Some(counts.bytes))
    );
    text.push_str(&format!(
        "adopted:   {} foreign file(s) into the index, {} refreshed, {} already bound\n",
        counts.adopted, counts.refreshed, counts.known
    ));
    if counts.conflicts > 0
        || counts.unsafe_names > 0
        || counts.service > 0
        || counts.missing_entries > 0
        || counts.uncommitted > 0
    {
        text.push_str(&format!(
            "skipped:   {} conflict(s), {} unrepresentable name(s), {} service key(s), {} \
             uncommitted file(s), {} managed file(s) with no index entry\n",
            counts.conflicts,
            counts.unsafe_names,
            counts.service,
            counts.uncommitted,
            counts.missing_entries
        ));
    }
    text
}
