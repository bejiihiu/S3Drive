//! `s3drive pool head`: the head record of one logical file.
//!
//! The head lives on the pinned control member (`<cp>/heads/<file_ref>.json`)
//! and is the control plane's visibility point; the local catalog's
//! `chunk_files` row is the local one. This verb reads both and prints them
//! side by side, so an operator can see whether the generation, the manifest
//! digest and the state agree.

use serde::Serialize;
use tokio_util::sync::CancellationToken;

use super::command::RefArgs;
use super::{Context, Report, load_document, open_assembly, pool_of, runtime};
use crate::engine::pool::Adapters;
use crate::error::CliError;

/// `pool head <name?> <KEY> [--json]`.
pub(crate) fn run(
    context: &Context,
    args: &RefArgs,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    let (name, key) = args.name_and_key();
    let config = load_document(context)?;
    let pool = pool_of(&config, context, name)?;
    if key.trim().is_empty() {
        return Err(CliError::message(
            "a file key is required: `pool head <name?> <KEY>`",
        ));
    }
    let assembly = open_assembly(context, &pool, &config, adapters)?;
    let row = {
        let guard = assembly
            .catalog()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .read_with(|conn| s3drive_catalog::pool::file_get(conn, key))
            .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?
    };
    let Some(row) = row else {
        return Err(CliError::message(format!(
            "the pool catalog knows no file {key:?}; the key is the logical key the mount uses \
             (`s3drive/data/<entry id>` for managed files)"
        )));
    };
    let file_ref = s3drive_manifest::FileRef::of_key(key);
    let runtime = runtime()?;
    let head = runtime
        .block_on(
            assembly
                .store()
                .plane()
                .read_head(&file_ref, CancellationToken::new()),
        )
        .map_err(|error| {
            CliError::message(format!(
                "the head record on the control member could not be read: {error}"
            ))
        })?;
    let report = report_of(key, &file_ref.to_string(), &row, head);
    if args.json {
        return Ok(Report::done(super::json(&report)?));
    }
    Ok(Report::done(text(&pool.name, &report)))
}

/// Both sides of the head question: the control record and the catalog row.
#[derive(Debug, Clone, Serialize)]
pub struct HeadReport {
    /// the logical file key.
    pub key: String,
    /// `blake3(file_key)` as 64 lowercase hex.
    pub file_ref: String,
    /// generation the control head names (or the catalog's when no head).
    pub generation: u64,
    /// control-plane key of the manifest generation.
    pub manifest_key: Option<String>,
    /// SHA-256 of the manifest (lowercase hex).
    pub manifest_sha256: Option<String>,
    /// the head object's own etag from the last conditional write.
    pub etag: Option<String>,
    /// `live`, `deleted` or `head-missing`.
    pub state: String,
    /// logical size the head names.
    pub size: u64,
    /// chunk size the head names.
    pub chunk_size: u64,
    /// when the head committed, ms since the epoch.
    pub committed_at_ms: Option<i64>,
    /// does the head say deleted?
    pub deleted: bool,
    /// the catalog row's generation.
    pub catalog_generation: u64,
    /// the catalog row's state (`live` or `deleted`).
    pub catalog_state: String,
    /// the catalog row's manifest digest.
    pub catalog_manifest_sha256: Option<String>,
    /// the catalog row's last head etag.
    pub catalog_head_etag: Option<String>,
    /// do the control head and the catalog row agree?
    pub consistent: bool,
}

fn report_of(
    key: &str,
    file_ref: &str,
    row: &s3drive_catalog::pool::FileRow,
    head: Option<(s3drive_manifest::HeadRecord, s3drive_core::Etag)>,
) -> HeadReport {
    let catalog_deleted = row.is_deleted();
    let catalog_state = if catalog_deleted { "deleted" } else { "live" }.to_owned();
    match head {
        Some((record, etag)) => {
            let state = if record.deleted {
                "deleted"
            } else if catalog_deleted {
                "catalog-deleted"
            } else {
                "live"
            }
            .to_owned();
            let consistent = record.generation == row.generation
                && record.deleted == catalog_deleted
                && row.manifest_sha256.as_deref() == Some(record.manifest_sha256.as_str());
            HeadReport {
                key: key.to_owned(),
                file_ref: file_ref.to_owned(),
                generation: record.generation,
                manifest_key: Some(record.manifest_key),
                manifest_sha256: Some(record.manifest_sha256),
                etag: Some(etag.to_string()),
                state,
                size: record.size,
                chunk_size: record.chunk_size,
                committed_at_ms: Some(record.committed_at_ms),
                deleted: record.deleted,
                catalog_generation: row.generation,
                catalog_state,
                catalog_manifest_sha256: row.manifest_sha256.clone(),
                catalog_head_etag: row.head_etag.clone(),
                consistent,
            }
        }
        None => HeadReport {
            key: key.to_owned(),
            file_ref: file_ref.to_owned(),
            generation: row.generation,
            manifest_key: None,
            manifest_sha256: row.manifest_sha256.clone(),
            etag: row.head_etag.clone(),
            state: "head-missing".to_owned(),
            size: row.size,
            chunk_size: row.chunk_size,
            committed_at_ms: None,
            deleted: catalog_deleted,
            catalog_generation: row.generation,
            catalog_state,
            catalog_manifest_sha256: row.manifest_sha256.clone(),
            catalog_head_etag: row.head_etag.clone(),
            consistent: false,
        },
    }
}

fn text(pool: &str, report: &HeadReport) -> String {
    let mut out = format!(
        "pool:     {pool}\nfile:     {}\nfile_ref: {}\n",
        report.key, report.file_ref
    );
    out.push_str(&format!(
        "head:     generation {}, etag {}, state {}{}\n",
        report.generation,
        report.etag.as_deref().unwrap_or("not recorded"),
        report.state,
        if report.deleted { " (deleted)" } else { "" }
    ));
    out.push_str(&format!(
        "manifest: {} (sha256 {}, {} bytes, {} chunk size)\n",
        report.manifest_key.as_deref().unwrap_or("not recorded"),
        report.manifest_sha256.as_deref().unwrap_or("not recorded"),
        report.size,
        report.chunk_size
    ));
    if let Some(committed) = report.committed_at_ms {
        out.push_str(&format!("committed: {committed} ms since the epoch\n"));
    }
    out.push_str(&format!(
        "catalog:  generation {}, state {}, manifest sha256 {}, head etag {}\n",
        report.catalog_generation,
        report.catalog_state,
        report
            .catalog_manifest_sha256
            .as_deref()
            .unwrap_or("not recorded"),
        report
            .catalog_head_etag
            .as_deref()
            .unwrap_or("not recorded")
    ));
    out.push_str(if report.consistent {
        "agree:    the control head and the catalog row agree\n"
    } else {
        "warning:  the control head and the catalog row do not agree; run `s3drive pool verify`\n"
    });
    out
}
