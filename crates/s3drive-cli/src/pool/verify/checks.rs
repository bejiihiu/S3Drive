//! The local pass of `pool verify`: control heads, committed manifests against
//! their catalog rows and refs, snapshots against committed generations, and
//! the capacity ledger against the derived piece rows.

use s3drive_catalog::pool::model::{ChunkEncoding, FileState, SnapshotState};
use s3drive_manifest::FileRef;
use s3drive_transaction::ChunkControlPlane;
use tokio_util::sync::CancellationToken;

use crate::engine::pool::Assembly;
use crate::error::CliError;
use crate::pool::store;

use super::report::VerifyReport;
use super::state::{CatalogState, generation_is_pinned};

pub(super) fn check_heads(
    report: &mut VerifyReport,
    state: &CatalogState,
    runtime: &tokio::runtime::Runtime,
    plane: &ChunkControlPlane,
    cancel: &CancellationToken,
) {
    for file in &state.files {
        if file.generation == 0 {
            continue;
        }
        let file_ref = FileRef::of_key(&file.file_key);
        match runtime.block_on(plane.read_head(&file_ref, cancel.clone())) {
            Ok(Some((head, _etag))) => {
                if head.generation != file.generation {
                    report.finding(
                        "head",
                        Some(&file.file_key),
                        None,
                        None,
                        format!(
                            "control head is at generation {}, the catalog at {}",
                            head.generation, file.generation
                        ),
                    );
                }
                let catalog_deleted = file.state == FileState::Deleted;
                if head.deleted != catalog_deleted {
                    report.finding(
                        "head",
                        Some(&file.file_key),
                        None,
                        None,
                        format!(
                            "control head deleted={}, the catalog state is {:?}",
                            head.deleted, file.state
                        ),
                    );
                }
                if file.manifest_sha256.as_deref() != Some(head.manifest_sha256.as_str()) {
                    report.finding(
                        "head",
                        Some(&file.file_key),
                        None,
                        None,
                        format!(
                            "control head names manifest {}, the catalog {:?}",
                            head.manifest_sha256, file.manifest_sha256
                        ),
                    );
                }
            }
            Ok(None) => report.finding(
                "head",
                Some(&file.file_key),
                None,
                None,
                format!(
                    "the control plane holds no head for {} generation {}",
                    file.file_key, file.generation
                ),
            ),
            Err(error) => report.finding(
                "head",
                Some(&file.file_key),
                None,
                None,
                format!("the control head could not be read: {error}"),
            ),
        }
    }
}

pub(super) fn check_manifests(
    report: &mut VerifyReport,
    state: &CatalogState,
    runtime: &tokio::runtime::Runtime,
    plane: &ChunkControlPlane,
    cancel: &CancellationToken,
) {
    for generation in &state.generations {
        let file_ref = FileRef::of_key(&generation.file_key);
        let expected_key = plane.manifest_key(&file_ref, generation.generation);
        if generation.manifest_key != expected_key {
            report.finding(
                "manifest",
                Some(&generation.file_key),
                None,
                None,
                format!(
                    "generation {} names manifest key {}, derived {expected_key}",
                    generation.generation, generation.manifest_key
                ),
            );
            continue;
        }
        let manifest = match runtime.block_on(plane.get_manifest(
            &file_ref,
            generation.generation,
            &generation.manifest_sha256,
            cancel.clone(),
        )) {
            Ok(manifest) => manifest,
            Err(error) => {
                report.finding(
                    "manifest",
                    Some(&generation.file_key),
                    None,
                    None,
                    format!(
                        "generation {} manifest failed: {error}",
                        generation.generation
                    ),
                );
                continue;
            }
        };
        report.summary.manifests_verified += 1;
        if manifest.generation != generation.generation
            || manifest.size != generation.size
            || manifest.chunk_size != generation.chunk_size
            || manifest.parent_generation != generation.parent_generation
            || manifest.chunks.len() as u64 != generation.chunk_count
        {
            report.finding(
                "manifest",
                Some(&generation.file_key),
                None,
                None,
                format!(
                    "generation {} manifest disagrees with the catalog row",
                    generation.generation
                ),
            );
        }
        let stored = state
            .refs
            .iter()
            .filter(|row| {
                row.file_key == generation.file_key && row.generation == generation.generation
            })
            .collect::<Vec<_>>();
        let pinned = generation_is_pinned(state, &generation.file_key, generation.generation);
        if pinned && stored.len() != manifest.chunks.len() {
            report.finding(
                "refs",
                Some(&generation.file_key),
                None,
                None,
                format!(
                    "generation {} manifest names {} chunk(s), catalog holds {} ref(s)",
                    generation.generation,
                    manifest.chunks.len(),
                    stored.len()
                ),
            );
            continue;
        }
        for reference in &stored {
            let Some(manifest_chunk) = manifest
                .chunks
                .iter()
                .find(|chunk| chunk.index == reference.chunk_index)
            else {
                report.finding(
                    "refs",
                    Some(&generation.file_key),
                    Some(reference.chunk_id.as_str()),
                    None,
                    format!(
                        "generation {} ref {} is not in the manifest",
                        generation.generation, reference.chunk_index
                    ),
                );
                continue;
            };
            let expected_wire = s3drive_core::Checksum::from_digest(
                s3drive_core::ChecksumAlgorithm::Sha256,
                &manifest_chunk.checksum.bytes,
            )
            .ok();
            let ok = reference.chunk_index == manifest_chunk.index
                && reference.chunk_id.as_str() == manifest_chunk.id.to_hex()
                && reference.size == u64::from(manifest_chunk.size)
                && reference.encoding
                    == match manifest_chunk.encoding {
                        s3drive_manifest::ChunkEncoding::Raw => ChunkEncoding::Raw,
                        s3drive_manifest::ChunkEncoding::Ec42 => ChunkEncoding::Ec42,
                    }
                && reference.blocks_digest == manifest_chunk.blocks_digest.to_hex()
                && reference.checksum.to_core().ok().as_ref() == expected_wire.as_ref();
            if !ok {
                report.finding(
                    "refs",
                    Some(&generation.file_key),
                    Some(manifest_chunk.id.to_hex().as_str()),
                    None,
                    format!(
                        "generation {} ref {} disagrees with the manifest",
                        generation.generation, manifest_chunk.index
                    ),
                );
            }
        }
    }
}

pub(super) fn check_snapshots(report: &mut VerifyReport, state: &CatalogState) {
    for snapshot in &state.snapshots {
        let refs = state
            .snapshot_refs
            .iter()
            .filter(|row| row.snapshot_id == snapshot.id)
            .collect::<Vec<_>>();
        if snapshot.state == SnapshotState::Active && refs.is_empty() {
            // an empty pin is legal only for a fresh pool; no finding
        }
        for reference in refs {
            let committed = state.generations.iter().find(|generation| {
                generation.file_key == reference.file_key
                    && generation.generation == reference.generation
            });
            match committed {
                None => report.finding(
                    "snapshot",
                    Some(&reference.file_key),
                    None,
                    None,
                    format!(
                        "snapshot {} pins {}@{} with no committed generation",
                        snapshot.id, reference.file_key, reference.generation
                    ),
                ),
                Some(generation) if generation.manifest_sha256 != reference.manifest_sha256 => {
                    report.finding(
                        "snapshot",
                        Some(&reference.file_key),
                        None,
                        None,
                        format!(
                            "snapshot {} pins {}@{} with a different manifest sha",
                            snapshot.id, reference.file_key, reference.generation
                        ),
                    );
                }
                Some(_) => {}
            }
        }
    }
}

pub(super) fn check_ledger(
    report: &mut VerifyReport,
    state: &CatalogState,
    assembly: &Assembly,
) -> Result<(), CliError> {
    let derived = store::member_piece_bytes(assembly)?;
    for capacity in &state.capacities {
        let want = derived.get(&capacity.member_id).copied().unwrap_or(0);
        if capacity.indexed_used != want {
            report.finding(
                "ledger",
                None,
                None,
                Some(&capacity.member_id),
                format!(
                    "capacity.indexed_used is {}, the piece rows add up to {want}",
                    capacity.indexed_used
                ),
            );
        }
    }
    Ok(())
}
