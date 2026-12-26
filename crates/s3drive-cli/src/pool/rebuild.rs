//! `s3drive pool rebuild-index <name>`: adopt `chunk_files` live rows into the
//! mount index and refresh their size and revision.
//!
//! The adoption rules live in `s3drive_catalog::pool_index`: managed keys
//! (`s3drive/data/<entry id>`) refresh their index entry in place, foreign keys
//! (`foreign/<member>/<key>`) are adopted at `<key>` bound to the full chunk key,
//! with revision `c<generation>-<sha16>` and `modified_at_ms` as the mtime. This
//! verb only opens the catalog and the index and prints the report.

use std::sync::PoisonError;
use std::time::SystemTime;

use s3drive_catalog::pool_index::{PoolRebuildOptions, PoolRebuildReport, rebuild_pool_index};
use s3drive_metadata::MetadataDb;
use s3drive_namespace::NamespaceMode;
use tokio_util::sync::CancellationToken;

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
    let mode = NamespaceMode::Managed(managed);
    let index_path = layout.index(&document.name);
    let mount_dir = layout.mount_dir(&document.name);
    std::fs::create_dir_all(&mount_dir)?;
    let now = SystemTime::now();
    let mut index = MetadataDb::open(&index_path, mode.clone(), now)?;

    let report = {
        let guard = catalog.lock().unwrap_or_else(PoisonError::into_inner);
        rebuild_pool_index(
            &mut index,
            &guard,
            &mode,
            PoolRebuildOptions::new().with_batch(PAGE),
            now,
            CancellationToken::new(),
        )
        .map_err(|error| CliError::integrity(format!("the pool catalog: {error}")))?
    };
    Ok(Report::done(render(&document.name, &report, &index_path)))
}

fn render(pool: &str, report: &PoolRebuildReport, index_path: &std::path::Path) -> String {
    let mut text = format!(
        "pool:      {pool}\nindex:     {}\nobjects:   {} live chunk file(s) ({})\n",
        index_path.display(),
        report.objects,
        bytes_of(Some(report.bytes))
    );
    text.push_str(&format!(
        "adopted:   {} foreign file(s) into the index, {} refreshed, {} already bound\n",
        report.files, report.refreshed, report.already_known
    ));
    if report.conflicts > 0
        || report.unsafe_names > 0
        || report.service > 0
        || report.missing_entries > 0
        || report.uncommitted > 0
    {
        text.push_str(&format!(
            "skipped:   {} conflict(s), {} unrepresentable name(s), {} service key(s), {} \
             uncommitted file(s), {} managed file(s) with no index entry\n",
            report.conflicts,
            report.unsafe_names,
            report.service,
            report.uncommitted,
            report.missing_entries
        ));
    }
    if report.cancelled {
        text.push_str("stopped early on request, run it again to finish\n");
    }
    text
}
