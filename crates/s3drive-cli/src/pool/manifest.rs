//! `s3drive pool manifest`: decode one manifest generation of a logical file.
//!
//! The manifest is immutable CBOR on the control member, addressed by
//! `(file_ref, generation)`. The local catalog's `chunk_generations` row carries
//! the key and the SHA-256 the manifest must hash to; this verb derives the key,
//! refuses a catalog row whose key or digest disagrees, fetches the manifest
//! through the control plane (which verifies the SHA-256 on the way in) and
//! prints the chunk table. A digest mismatch is an integrity refusal (exit 25),
//! never a decoded manifest.

use serde::Serialize;
use tokio_util::sync::CancellationToken;

use super::command::ManifestArgs;
use super::error::PoolError;
use super::{Context, Report, load_document, open_assembly, pool_of, runtime};
use crate::engine::pool::Adapters;
use crate::error::{CliError, Outcome};

/// `pool manifest <name?> <KEY> [--generation N] [--json]`.
pub(crate) fn run(
    context: &Context,
    args: &ManifestArgs,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    let (name, key) = args.name_and_key();
    let config = load_document(context)?;
    let pool = pool_of(&config, context, name)?;
    if key.trim().is_empty() {
        return Err(CliError::message(
            "a file key is required: `pool manifest <name?> <KEY>`",
        ));
    }
    let assembly = open_assembly(context, &pool, &config, adapters)?;
    let (row, generation_row) = {
        let guard = assembly
            .catalog()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let file = guard
            .read_with(|conn| s3drive_catalog::pool::file_get(conn, key))
            .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?;
        let Some(file) = file else {
            return Err(CliError::message(format!(
                "the pool catalog knows no file {key:?}"
            )));
        };
        let generation = args.generation.unwrap_or(file.generation);
        if generation == 0 {
            return Err(CliError::message(format!(
                "file {key:?} has no committed generation yet; there is no manifest to decode"
            )));
        }
        let generation_row = guard
            .read_with(|conn| s3drive_catalog::pool::generation_get(conn, key, generation))
            .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?;
        (file, generation_row)
    };
    let Some(generation_row) = generation_row else {
        return Err(CliError::message(format!(
            "the pool catalog holds no generation {} of {key:?}",
            args.generation.unwrap_or(row.generation)
        )));
    };
    let file_ref = s3drive_manifest::FileRef::of_key(key);
    if row.file_ref.as_str() != file_ref.to_string() {
        return Err(CliError::integrity(format!(
            "the catalog row for {key:?} names file_ref {}, and blake3(file_key) is {}",
            row.file_ref, file_ref
        )));
    }
    let plane = assembly.store().plane();
    let derived_key = plane.manifest_key(&file_ref, generation_row.generation);
    if generation_row.manifest_key != derived_key {
        return Err(CliError::integrity(format!(
            "the catalog records manifest key {} for {key:?} generation {}, and the key derived \
             from the file and generation is {derived_key}; nothing was decoded",
            generation_row.manifest_key, generation_row.generation
        )));
    }
    let runtime = runtime()?;
    let manifest = runtime
        .block_on(plane.get_manifest(
            &file_ref,
            generation_row.generation,
            &generation_row.manifest_sha256,
            CancellationToken::new(),
        ))
        .map_err(|error| match error {
            s3drive_transaction::ControlError::Corrupt { what, reason } => CliError::Pool(
                PoolError::Integrity(format!("the manifest {what} failed verification: {reason}")),
            ),
            s3drive_transaction::ControlError::Manifest(error) => CliError::Pool(
                PoolError::Integrity(format!("the manifest could not be decoded: {error}")),
            ),
            other => CliError::message(format!(
                "the manifest on the control member could not be read: {other}"
            )),
        })?;
    manifest
        .validate()
        .map_err(|error| CliError::integrity(format!("the manifest is not valid: {error}")))?;
    // the decoded manifest must describe the generation the catalog recorded
    if manifest.file_ref != file_ref
        || manifest.generation != generation_row.generation
        || manifest.size != generation_row.size
        || manifest.chunk_size != generation_row.chunk_size
        || manifest.chunks.len() as u64 != generation_row.chunk_count
    {
        return Err(CliError::integrity(format!(
            "the manifest names file {} generation {} ({}, {} chunks), and the catalog records \
             generation {} ({}, {} chunks); nothing was printed as a valid manifest",
            manifest.file_ref,
            manifest.generation,
            manifest.size,
            manifest.chunks.len(),
            generation_row.generation,
            generation_row.size,
            generation_row.chunk_count
        )));
    }
    let summary = ManifestSummary {
        key: key.to_owned(),
        file_ref: file_ref.to_string(),
        generation: manifest.generation,
        parent_generation: manifest.parent_generation,
        manifest_key: generation_row.manifest_key.clone(),
        manifest_sha256: generation_row.manifest_sha256.clone(),
        size: manifest.size,
        chunk_size: manifest.chunk_size,
        block_size: manifest.block_size,
        chunk_count: manifest.chunks.len(),
        created_at_ms: manifest.created_at_ms,
        chunks: manifest
            .chunks
            .iter()
            .map(|chunk| ManifestChunkLine {
                index: chunk.index,
                id: chunk.id.to_hex(),
                size: chunk.size,
                encoding: match chunk.encoding {
                    s3drive_manifest::ChunkEncoding::Raw => "raw",
                    s3drive_manifest::ChunkEncoding::Ec42 => "ec-4-2",
                }
                .to_owned(),
                checksum: chunk.checksum.to_hex(),
                blocks_digest: chunk.blocks_digest.to_hex(),
            })
            .collect(),
    };
    if args.json {
        return Ok(Report::done(super::json(&summary)?));
    }
    Ok(Report {
        text: text(&summary),
        outcome: Outcome::DONE,
    })
}

/// The decoded manifest, safe to print: ids, sizes and digests only.
#[derive(Debug, Clone, Serialize)]
pub struct ManifestSummary {
    /// the logical file key.
    pub key: String,
    /// `blake3(file_key)` as 64 lowercase hex.
    pub file_ref: String,
    /// the generation this manifest describes.
    pub generation: u64,
    /// the generation it was derived from, absent for generation 1.
    pub parent_generation: Option<u64>,
    /// control-plane key of the manifest object.
    pub manifest_key: String,
    /// the manifest's verified SHA-256 (lowercase hex).
    pub manifest_sha256: String,
    /// logical file size in bytes.
    pub size: u64,
    /// chunk size profile in bytes.
    pub chunk_size: u64,
    /// verified block size (1 MiB).
    pub block_size: u32,
    /// how many chunks the manifest lists.
    pub chunk_count: usize,
    /// when the generation committed, ms since the epoch.
    pub created_at_ms: i64,
    /// the chunk table, in file order.
    pub chunks: Vec<ManifestChunkLine>,
}

/// One row of the chunk table.
#[derive(Debug, Clone, Serialize)]
pub struct ManifestChunkLine {
    /// position in the file.
    pub index: u64,
    /// chunk id (64 lowercase hex).
    pub id: String,
    /// chunk size in bytes.
    pub size: u32,
    /// `raw` or `ec-4-2`.
    pub encoding: String,
    /// chunk content digest (hex).
    pub checksum: String,
    /// anchor over the chunk's per-1-MiB block digests (hex).
    pub blocks_digest: String,
}

fn text(summary: &ManifestSummary) -> String {
    let mut out = format!(
        "pool file: {}\nfile_ref:  {}\ngeneration: {} (parent {}, created {} ms)\nmanifest:  {} \
         (sha256 {})\nsize:      {} bytes, chunk size {} bytes, block size {} bytes, {} chunk(s)\n",
        summary.key,
        summary.file_ref,
        summary.generation,
        summary
            .parent_generation
            .map_or_else(|| "-".to_owned(), |parent| parent.to_string()),
        summary.created_at_ms,
        summary.manifest_key,
        summary.manifest_sha256,
        summary.size,
        summary.chunk_size,
        summary.block_size,
        summary.chunk_count
    );
    if summary.chunks.is_empty() {
        out.push_str("chunks:    (none; a zero-byte file)\n");
        return out;
    }
    out.push_str("chunks:\n");
    out.push_str("  index  size          encoding  id\n");
    for chunk in &summary.chunks {
        out.push_str(&format!(
            "  {:<6} {:<13} {:<9} {}\n",
            chunk.index, chunk.size, chunk.encoding, chunk.id
        ));
    }
    out
}
