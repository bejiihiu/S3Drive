//! Pure planning bits of the migration: which protection a file gets, the
//! manifest byte cap, and the dry-run estimate (objects, bytes to read and to
//! write, chunks and pieces per protection).
//!
//! The estimate never allocates per chunk and never touches a member: chunk
//! geometry is closed-form (`size / chunk_size` full chunks plus a tail) and
//! the stored bytes per chunk come from `s3drive_capacity::footprint`, the one
//! formula the engine uses for real writes. Hostile row sizes saturate instead
//! of wrapping.

use std::collections::BTreeMap;

use s3drive_capacity::footprint;
use s3drive_catalog::legacy_v2::{LegacyLocation, LegacyObject};
use s3drive_manifest::Protection;

use crate::policy::{ChunkPolicy, protection_to_capacity};

use super::{MigrateEstimate, MigratePaths};

/// The spelling the report uses for a protection (`single`, `mirror-2`,
/// `ec-4-2`), the same one `chunk_uploads.protection` stores.
pub(super) const fn protection_name(protection: Protection) -> &'static str {
    match protection {
        Protection::Single => "single",
        Protection::Mirror2 => "mirror-2",
        Protection::Ec42 => "ec-4-2",
    }
}

/// Protection for one v2 object: the `[pool.chunks]` rule for its mount path
/// when a resolver finds one, otherwise the policy default.
pub(super) fn protection_for(
    policy: &ChunkPolicy,
    paths: Option<&dyn MigratePaths>,
    file_key: &str,
) -> Protection {
    let logical = paths.and_then(|paths| paths.logical_path(file_key));
    policy.protection_for(logical.as_deref())
}

/// The manifest byte cap for this migration: the policy's cap, never above the
/// control plane's hard ceiling (publish decodes with that ceiling).
pub(super) fn manifest_cap(policy: &ChunkPolicy) -> usize {
    policy
        .max_manifest_bytes
        .min(s3drive_transaction::MAX_MANIFEST_BYTES)
}

/// Totals of a dry run; copied into the report.
#[derive(Debug, Default)]
pub(super) struct DryRunTotals {
    pub bytes_read: u64,
    pub bytes_written: u64,
    pub chunks: u64,
    pub pieces: u64,
}

fn pieces_per_chunk(protection: Protection) -> u64 {
    match protection {
        Protection::Single => 1,
        Protection::Mirror2 => 2,
        Protection::Ec42 => 6,
    }
}

/// Physical bytes one chunk of `len` bytes stores under `protection`
/// (`s3drive_capacity::footprint`; a legal chunk never errors, hostile sizes
/// fall back to zero instead of panicking).
fn stored_bytes(len: u64, protection: Protection) -> u64 {
    let capacity = protection_to_capacity(protection);
    footprint(len, capacity).map_or(0, |footprint| footprint.stored)
}

/// Estimate every live object for `--dry-run`, grouped by protection.
pub(super) fn dry_run_estimates(
    objects: &[(LegacyObject, Vec<LegacyLocation>)],
    policy: &ChunkPolicy,
    paths: Option<&dyn MigratePaths>,
) -> (Vec<MigrateEstimate>, DryRunTotals) {
    let mut by_protection: BTreeMap<&'static str, MigrateEstimate> = BTreeMap::new();
    let mut totals = DryRunTotals::default();
    let chunk_size = policy.chunk_size;
    for (object, _) in objects {
        let protection = protection_for(policy, paths, &object.key);
        let name = protection_name(protection);
        let entry = by_protection
            .entry(name)
            .or_insert_with(|| MigrateEstimate {
                protection: name.to_owned(),
                ..MigrateEstimate::default()
            });
        entry.objects = entry.objects.saturating_add(1);
        entry.bytes_read = entry.bytes_read.saturating_add(object.size);
        totals.bytes_read = totals.bytes_read.saturating_add(object.size);
        if object.size == 0 || chunk_size == 0 {
            continue;
        }
        let full = object.size / chunk_size;
        let tail = object.size % chunk_size;
        let chunks = full.saturating_add(u64::from(tail > 0));
        let mut stored = stored_bytes(chunk_size, protection).saturating_mul(full);
        if tail > 0 {
            stored = stored.saturating_add(stored_bytes(tail, protection));
        }
        let pieces = chunks.saturating_mul(pieces_per_chunk(protection));
        entry.chunks = entry.chunks.saturating_add(chunks);
        entry.pieces = entry.pieces.saturating_add(pieces);
        entry.bytes_written = entry.bytes_written.saturating_add(stored);
        totals.chunks = totals.chunks.saturating_add(chunks);
        totals.pieces = totals.pieces.saturating_add(pieces);
        totals.bytes_written = totals.bytes_written.saturating_add(stored);
    }
    (by_protection.into_values().collect(), totals)
}
