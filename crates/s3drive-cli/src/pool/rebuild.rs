//! `s3drive pool rebuild-index`: adopt what the pool catalog holds into the
//! volume's index.
//!
//! A pool mount lists `mounts/<pool>/index.db`, where a managed entry names its
//! object by entry id; the pool catalog knows objects by key (imported,
//! attached, restored, written from another host). This verb runs the catalog's
//! own rebuild (`s3drive_catalog::rebuild_pool_index`) so those keys become
//! files in `S:\` at their logical path, without moving a byte.
//!
//! Local only: it reads two sqlite files and asks no member anything, so it
//! works with the pool unmounted and offline. It is idempotent, reads the
//! catalog in bounded pages, and never replaces an index entry that already
//! holds a different key. An interrupt leaves what landed in place; the next
//! run continues from zero because every adopted path is known then.

use std::time::{Duration, SystemTime};

use s3drive_catalog::federation::{PoolCatalog, PoolMeta};
use s3drive_catalog::{PoolRebuildOptions, rebuild_pool_index};
use s3drive_metadata::MetadataDb;
use s3drive_namespace::NamespaceMode;
use tokio_util::sync::CancellationToken;

use super::command::RebuildIndexArgs;
use super::{Context, Report, load_document, pool_of, shown};
use crate::engine::{Layout, pool as assembly};
use crate::error::CliError;

/// `pool rebuild-index <pool>`.
pub(crate) fn run(context: &Context, args: &RebuildIndexArgs) -> Result<Report, CliError> {
    let config = load_document(context)?;
    let pool = pool_of(&config, context, Some(&args.pool))?;
    let layout = Layout::under(context.data_dir.clone());
    let catalog_path = layout.pool_catalog(&pool.name);
    if !catalog_path.is_file() {
        return Err(CliError::message(format!(
            "pool {:?} has no catalog at {}: nothing has opened it yet, so there is nothing to \
             adopt into the volume",
            pool.name,
            shown(&catalog_path)
        )));
    }
    let catalog = PoolCatalog::open(&catalog_path, PoolMeta::new(&pool.name), context.now_ms)
        .map_err(|error| {
            CliError::message(format!(
                "the pool catalog at {} could not be read: {error}",
                shown(&catalog_path)
            ))
        })?;
    let mode = NamespaceMode::Managed(assembly::pool_namespace()?);
    let index_path = layout.index(&pool.name);
    std::fs::create_dir_all(layout.mount_dir(&pool.name))?;
    let now = SystemTime::UNIX_EPOCH + Duration::from_millis(context.now_ms);
    let mut index = MetadataDb::open(&index_path, mode.clone(), now).map_err(|error| {
        CliError::message(format!(
            "the volume index at {} could not be opened: {error}",
            shown(&index_path)
        ))
    })?;
    let report = rebuild_pool_index(
        &mut index,
        &catalog,
        &mode,
        PoolRebuildOptions::new(),
        now,
        CancellationToken::new(),
    )
    .map_err(|error| {
        CliError::message(format!(
            "the pool catalog could not be adopted into {}: {error}",
            shown(&index_path)
        ))
    })?;

    let mut text = format!(
        "pool:     {}\ncatalog:  {}\nindex:    {}\n",
        pool.name,
        shown(&catalog_path),
        shown(&index_path)
    );
    text.push_str(&format!("{}\n", report.render()));
    if report.conflicts > 0 {
        text.push_str(
            "note:     a conflicting path is never replaced: the old binding still describes the \
             volume's file, and both objects stay in the catalog\n",
        );
    }
    if report.cancelled {
        text.push_str("note:     stopped early; run the command again to finish\n");
    }
    Ok(Report::done(text))
}
