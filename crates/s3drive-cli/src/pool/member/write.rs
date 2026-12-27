//! Saving a `[pool]` table edit: validate the table and the whole document,
//! splice the region, and seal one member's keys into its own file.

use std::path::Path;

use s3drive_config::{Config, PoolConfig};
use s3drive_credentials::{Keys, Scope};

use crate::error::CliError;
use crate::pool::{Context, Report, document};

use super::errors::{config_error, document_error, validation_error};

/// Render, splice, prove, and (only then) write.
pub(super) fn write(
    context: &Context,
    config: &Config,
    pool: &PoolConfig,
    headline: &str,
) -> Result<Report, CliError> {
    // the table first, then the whole document: a pool name or a drive letter
    // that collides with a mount is the document's refusal, not the table's
    pool.validate().map_err(validation_error)?;
    let mut candidate = config.clone();
    candidate.pool = Some(pool.clone());
    candidate.validate().map_err(validation_error)?;

    let original = std::fs::read_to_string(&context.config_path)?;
    let edited = document::apply(&original, pool).map_err(config_error)?;
    let mut text = String::new();
    if !headline.is_empty() {
        text.push_str(&format!("pool:     {} -- {headline}", pool.name));
    }
    text.push_str(&document::commit(context, &original, &edited)?);
    text.push_str(&format!(
        "note:     a running mount of pool {:?} applies this within a few seconds (the store \
         re-reads the document on its reload window); no remount is needed\n",
        pool.name
    ));
    Ok(Report::done(text))
}

/// Seal one member's keys into its own file.
///
/// The file inherits the credentials directory's ACL (the installer creates it
/// for exactly this), which is why nothing here touches `icacls`: a report
/// command running as the wrong user must not be able to widen it.
pub(super) fn seal(path: &Path, member: &str, endpoint: &str, keys: &Keys) -> Result<(), CliError> {
    let blob = s3drive_credentials::encrypt_for_member(keys, member, endpoint, Scope::CurrentUser)
        .map_err(|error| document_error(format!("member {member:?} keys: {error}")))?;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let temporary = path.with_extension("tmp");
    std::fs::write(&temporary, &blob)?;
    std::fs::rename(&temporary, path).map_err(|error| {
        let _ = std::fs::remove_file(&temporary);
        CliError::from(error)
    })
}
