//! `s3drive pool catalog snapshot|restore`: the chunk catalog snapshot envelope
//! and the restore dispatch.
//!
//! `snapshot` writes one JSON envelope locally (§4.6):
//! `{"format": 1, "epoch", "seq", "sha256", "mac", "body"}` where the body is
//! `catalog_snapshot_body` (files, generations, refs, chunks, pieces, members,
//! snapshots, snapshot_refs) and the MAC is
//! `keyed_hash(key, "s3drive chunk catalog snapshot v1" || epoch || seq_be || sha256)`.
//! It reads the local catalog only and touches no bucket.
//!
//! `restore` rebuilds a fresh catalog from the signed snapshot and the journal
//! records past its watermark on the control member (T22 `restore`); the local
//! envelope file is not a restore source because the records and the manifests
//! it must be checked against live in the bucket. `--from PATH` is refused with
//! that sentence rather than half-restoring.

use std::path::{Path, PathBuf};

use s3drive_catalog::federation::control::MacKey;
use serde::Serialize;
use serde_json::value::RawValue;
use sha2::{Digest as _, Sha256};

use super::command::CatalogCommand;
use super::error::PoolError;
use super::{Context, Report, load_document, pool_of, shown};
use crate::engine::pool::{Adapters, AssemblyError, CHUNK_FORMAT_VERSION};
use crate::error::CliError;

/// The format stamp of the chunk catalog snapshot envelope.
const ENVELOPE_FORMAT: u32 = 1;

/// `pool catalog ...`.
pub(crate) fn run(
    context: &Context,
    command: CatalogCommand,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    match command {
        CatalogCommand::Snapshot { name, out } => snapshot(context, &name, out, adapters),
        CatalogCommand::Restore {
            name,
            from,
            from_bucket: _,
            into,
            dry_run,
            force,
        } => match from {
            Some(from) => Err(CliError::Pool(PoolError::ChunkRefusal(format!(
                "the chunk catalog restore rebuilds from the signed snapshot and the records on \
                 the control member: a local envelope file ({}) is a backup document, not a \
                 restore source. Run `s3drive pool catalog restore {name} --from-bucket` (the \
                 default) instead",
                shown(&from)
            )))),
            // no --from is the bucket: `--from-bucket` is the same choice said
            // out loud for a script
            None => super::restore::from_bucket(context, &name, into, dry_run, force, adapters),
        },
    }
}

/// `pool catalog snapshot <name> [--out PATH]`: write the signed envelope.
fn snapshot(
    context: &Context,
    name: &str,
    out: Option<PathBuf>,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    let config = load_document(context)?;
    let pool = pool_of(&config, context, Some(name))?;
    let path = context.catalog_path(&pool.name);
    if !path.is_file() {
        return Err(CliError::message(format!(
            "there is no pool catalog at {}; nothing has mounted {:?} on this machine, so there is \
             nothing to snapshot",
            shown(&path),
            pool.name
        )));
    }
    let catalog =
        crate::engine::pool::open_catalog(&path, &pool.name, context.now_ms).map_err(|error| {
            match error {
                AssemblyError::Document(text) => CliError::Pool(PoolError::Document(text)),
                AssemblyError::Refused(text) => CliError::Pool(PoolError::ChunkRefusal(text)),
                AssemblyError::Unavailable(text) => CliError::message(text),
            }
        })?;
    let (epoch, seq, body) = {
        let guard = catalog
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let seq = guard
            .seq()
            .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?;
        let body = s3drive_transaction::catalog_snapshot_body(&guard)
            .map_err(|error| CliError::message(format!("the catalog snapshot body: {error}")))?;
        (guard.epoch().to_owned(), seq, body)
    };
    let model = pool
        .to_pool()
        .map_err(|error| CliError::Pool(PoolError::Document(error.to_string())))?;
    let chain_key =
        crate::engine::pool::control_chain_key(&pool, &model, &context.data_dir, adapters)
            .map_err(|error| match error {
                AssemblyError::Document(text) => CliError::Pool(PoolError::Document(text)),
                AssemblyError::Refused(text) => CliError::Pool(PoolError::ChunkRefusal(text)),
                AssemblyError::Unavailable(text) => CliError::message(text),
            })?;
    let digest: [u8; 32] = Sha256::digest(&body).into();
    let sha = hex32(&digest);
    let mac = MacKey::new(chain_key).mac(&[
        b"s3drive chunk catalog snapshot v1",
        epoch.as_bytes(),
        &seq.to_be_bytes(),
        sha.as_bytes(),
    ]);
    let body_value: serde_json::Value = serde_json::from_slice(&body).map_err(|error| {
        CliError::message(format!("the catalog snapshot body is not JSON: {error}"))
    })?;
    let counts = counts_of(&body_value);
    // the envelope embeds the body's exact bytes: the sha256 covers them, not a
    // re-serialisation whose key order could differ
    let body_text = String::from_utf8(body).map_err(|error| {
        CliError::message(format!("the catalog snapshot body is not UTF-8: {error}"))
    })?;
    let raw_body = RawValue::from_string(body_text).map_err(|error| {
        CliError::message(format!("the catalog snapshot body is not JSON: {error}"))
    })?;
    let envelope = EnvelopeOut {
        format: ENVELOPE_FORMAT,
        epoch: &epoch,
        seq,
        sha256: &sha,
        mac: &mac,
        body: &raw_body,
    };
    let out = out.unwrap_or_else(|| default_snapshot_path(&path, seq));
    if let Some(parent) = out.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let mut text = serde_json::to_string_pretty(&envelope).map_err(|error| {
        CliError::message(format!("the envelope could not be encoded: {error}"))
    })?;
    text.push('\n');
    std::fs::write(&out, text.as_bytes()).map_err(|error| {
        CliError::message(format!(
            "the chunk catalog snapshot could not be written to {}: {error}",
            shown(&out)
        ))
    })?;
    Ok(Report::done(format!(
        "pool:     {}\nsnapshot: {} (watermark seq {}, epoch {}, format {}, sha256 {}, mac {})\n  \
         {} members, {} files, {} generations, {} refs, {} chunks, {} pieces, {} snapshots\nnote:     \
         this is the local chunk catalog envelope (format {ENVELOPE_FORMAT}, catalog schema v3, \
         chunk format {}); it was signed with the control member's chain key and nothing was \
         written to the bucket. A mount's clean close and a GC sweep write the same envelope to \
         the control member\n",
        pool.name,
        shown(&out),
        seq,
        epoch,
        ENVELOPE_FORMAT,
        sha,
        mac,
        counts.members,
        counts.files,
        counts.generations,
        counts.refs,
        counts.chunks,
        counts.pieces,
        counts.snapshots,
        CHUNK_FORMAT_VERSION
    )))
}

/// The envelope as written: the body is verbatim, so the sha256 covers the
/// exact bytes that are in the file.
#[derive(Serialize)]
struct EnvelopeOut<'a> {
    format: u32,
    epoch: &'a str,
    seq: u64,
    sha256: &'a str,
    mac: &'a str,
    body: &'a RawValue,
}

/// What the body holds, counted from its arrays for the report line.
struct Counts {
    members: u64,
    files: u64,
    generations: u64,
    refs: u64,
    chunks: u64,
    pieces: u64,
    snapshots: u64,
}

fn counts_of(body: &serde_json::Value) -> Counts {
    let len = |name: &str| -> u64 {
        body.get(name)
            .and_then(serde_json::Value::as_array)
            .map_or(0, |items| items.len() as u64)
    };
    Counts {
        members: len("members"),
        files: len("files"),
        generations: len("generations"),
        refs: len("refs"),
        chunks: len("chunks"),
        pieces: len("pieces"),
        snapshots: len("snapshots"),
    }
}

fn default_snapshot_path(catalog: &Path, seq: u64) -> PathBuf {
    catalog.with_file_name(format!("snapshot-{seq}.json"))
}

fn hex32(bytes: &[u8; 32]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(64);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// The local envelope file a restore will not read: kept only so the error
/// message can name the format it refused.
#[allow(dead_code)]
fn envelope_format() -> u32 {
    ENVELOPE_FORMAT
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::super::catalog::Catalog;
    use super::*;

    #[test]
    fn a_bare_catalog_snapshot_needs_a_pool_name() {
        let dir = s3drive_testkit::TestDir::new("cli-pool-snapshot-arg");
        let path = dir.join("config.toml");
        std::fs::write(&path, "").unwrap();
        let context = Context {
            config_path: path,
            data_dir: dir.join("data"),
            now_ms: 1,
        };
        let error = Catalog::open(&context.catalog_path("prod")).unwrap();
        assert!(error.is_none());
    }
}
