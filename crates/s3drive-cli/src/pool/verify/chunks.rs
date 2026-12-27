//! The per-chunk local checks: refs against the chunk row, piece row shape and
//! states, and distinct failure domains across a chunk's pieces.

use std::collections::{BTreeMap, BTreeSet};

use s3drive_catalog::pool::model::{ChunkEncoding, PieceRole, PieceRow, PieceState};
use s3drive_manifest::blocks_digest_anchor;
use s3drive_pool::MemberId;

use crate::pool::store;

use super::report::VerifyReport;
use super::state::CatalogState;

pub(super) fn check_chunk(
    report: &mut VerifyReport,
    state: &CatalogState,
    entry: &store::ChunkWithPieces,
    member_filter: Option<&MemberId>,
) {
    let chunk = &entry.chunk;
    let id = chunk.id.as_str();
    if !chunk.ready {
        report.finding("chunk", None, Some(id), None, "the chunk row is not ready");
    }
    let (blocks, remainder) = chunk.block_digests.as_chunks::<32>();
    if !remainder.is_empty() {
        report.finding(
            "chunk",
            None,
            Some(id),
            None,
            "block_digests is not a whole number of 32-byte digests",
        );
    } else {
        let anchor = blocks_digest_anchor(blocks).to_hex();
        for reference in state.refs.iter().filter(|row| row.chunk_id == chunk.id) {
            if reference.size != chunk.size
                || reference.checksum.to_string() != chunk.checksum.to_string()
                || reference.encoding != chunk.encoding
                || reference.blocks_digest != anchor
            {
                report.finding(
                    "refs",
                    Some(&reference.file_key),
                    Some(id),
                    None,
                    format!(
                        "ref {}/{} disagrees with the chunk row (size/checksum/encoding/anchor)",
                        reference.file_key, reference.chunk_index
                    ),
                );
            }
        }
    }
    // pieces: shape, states and domains
    let rows: Vec<&PieceRow> = entry
        .pieces
        .iter()
        .filter(|row| member_filter.is_none_or(|member| row.member_id == member.as_str()))
        .collect();
    if member_filter.is_none() {
        match chunk.encoding {
            ChunkEncoding::Raw => {
                let copies = usize::from(chunk.copies.clamp(1, 2));
                let primaries = rows
                    .iter()
                    .filter(|row| row.role == PieceRole::Primary)
                    .count();
                let replicas = rows
                    .iter()
                    .filter(|row| row.role == PieceRole::Replica)
                    .count();
                if primaries < 1 || replicas > usize::from(chunk.copies.saturating_sub(1)) {
                    report.finding(
                        "pieces",
                        None,
                        Some(id),
                        None,
                        format!(
                            "raw chunk copies={copies} holds {primaries} primary and {replicas} replica row(s)"
                        ),
                    );
                }
                if rows.len() != copies {
                    report.finding(
                        "pieces",
                        None,
                        Some(id),
                        None,
                        format!("raw chunk copies={copies} has {} piece row(s)", rows.len()),
                    );
                }
            }
            ChunkEncoding::Ec42 => {
                let indices: BTreeSet<u8> = rows.iter().map(|row| row.piece_index).collect();
                if rows.len() != 6 || indices.len() != 6 || (0..6).any(|i| !indices.contains(&i)) {
                    report.finding(
                        "pieces",
                        None,
                        Some(id),
                        None,
                        format!(
                            "ec-4-2 chunk has {} piece row(s) over {} shard index(es), expected 6",
                            rows.len(),
                            indices.len()
                        ),
                    );
                }
            }
        }
        for row in &rows {
            if row.state != PieceState::Present {
                report.finding(
                    "pieces",
                    None,
                    Some(id),
                    Some(&row.member_id),
                    format!(
                        "piece {} is in state {}",
                        row.piece_index,
                        row.state.as_str()
                    ),
                );
            }
        }
        // distinct failure domains: mirror replicas and EC shards
        let needs_domains = chunk.encoding == ChunkEncoding::Ec42 || chunk.copies >= 2;
        if needs_domains {
            let mut seen: BTreeMap<String, String> = BTreeMap::new();
            for row in &rows {
                if row.state == PieceState::Missing {
                    continue;
                }
                let Some(domain) = state.member_domains.get(&row.member_id) else {
                    report.finding(
                        "domain",
                        None,
                        Some(id),
                        Some(&row.member_id),
                        "the member has no declared failure domain",
                    );
                    continue;
                };
                if let Some(other) = seen.insert(domain.clone(), row.member_id.clone()) {
                    report.finding(
                        "domain",
                        None,
                        Some(id),
                        Some(&row.member_id),
                        format!(
                            "pieces on {} and {other} share failure domain {domain}",
                            row.member_id
                        ),
                    );
                }
            }
        }
    }
}
