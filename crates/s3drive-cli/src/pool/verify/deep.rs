//! The deep pass of `pool verify`: re-read the selected chunks and shards from
//! the member stores, verify every piece checksum and check the content
//! against the chunk row (for EC, after reconstructing four verified shards).

use s3drive_catalog::pool::model::{ChunkEncoding, PieceRow, PieceState};
use s3drive_catalog::pool::{ChunkId, ChunkRow};
use s3drive_core::{ByteRange, ObjectKey};
use s3drive_pool::MemberId;
use s3drive_storage::GetRangeRequest;
use tokio_util::sync::CancellationToken;

use crate::engine::pool::Assembly;
use crate::pool::store;

use super::report::VerifyReport;
use super::state::CatalogState;

pub(super) fn select_deep_chunks(
    state: &CatalogState,
    filter: Option<&ChunkId>,
    sample: Option<u32>,
) -> Vec<String> {
    let mut ids: Vec<String> = match filter {
        Some(filter) => state
            .chunks
            .iter()
            .filter(|entry| &entry.chunk.id == filter)
            .map(|entry| entry.chunk.id.to_string())
            .collect(),
        None => state
            .chunks
            .iter()
            .map(|entry| entry.chunk.id.to_string())
            .collect(),
    };
    if let Some(sample) = sample {
        // stable order: sort by a hash of the id, take the first N
        ids.sort_by_key(|id| blake3::hash(id.as_bytes()).to_hex().to_string());
        ids.truncate(sample as usize);
    }
    ids
}

pub(super) async fn deep_check(
    report: &mut VerifyReport,
    assembly: &Assembly,
    entry: &store::ChunkWithPieces,
    member_filter: Option<&MemberId>,
    cancel: &CancellationToken,
) {
    let chunk = &entry.chunk;
    let id = chunk.id.clone().to_string();
    let rows: Vec<PieceRow> = entry
        .pieces
        .iter()
        .filter(|row| member_filter.is_none_or(|member| row.member_id == member.as_str()))
        .filter(|row| row.state != PieceState::Missing)
        .cloned()
        .collect();
    match chunk.encoding {
        ChunkEncoding::Raw => {
            for row in &rows {
                report.summary.deep_pieces += 1;
                match read_piece(assembly, row, cancel).await {
                    Ok(data) => {
                        if data.len() as u64 != chunk.size {
                            report.finding(
                                "deep",
                                None,
                                Some(&id),
                                Some(&row.member_id),
                                format!(
                                    "raw piece holds {} bytes, the chunk is {}",
                                    data.len(),
                                    chunk.size
                                ),
                            );
                            continue;
                        }
                        if let Err(detail) = verify_piece_checksum(&row.checksum, &data) {
                            report.finding("deep", None, Some(&id), Some(&row.member_id), detail);
                            continue;
                        }
                        if let Err(detail) = verify_content(chunk, &data) {
                            report.finding("deep", None, Some(&id), Some(&row.member_id), detail);
                        }
                    }
                    Err(detail) => {
                        report.finding("deep", None, Some(&id), Some(&row.member_id), detail);
                    }
                }
            }
        }
        ChunkEncoding::Ec42 => {
            let shard_size =
                usize::try_from(s3drive_capacity::shard_size_for(chunk.size)).unwrap_or(usize::MAX);
            let mut good: Vec<(u8, Vec<u8>)> = Vec::new();
            for row in &rows {
                report.summary.deep_pieces += 1;
                match read_piece(assembly, row, cancel).await {
                    Ok(data) => {
                        if data.len() != shard_size {
                            report.finding(
                                "deep",
                                None,
                                Some(&id),
                                Some(&row.member_id),
                                format!(
                                    "shard {} holds {} bytes, the shard size is {shard_size}",
                                    row.piece_index,
                                    data.len()
                                ),
                            );
                            continue;
                        }
                        if let Err(detail) = verify_piece_checksum(&row.checksum, &data) {
                            report.finding("deep", None, Some(&id), Some(&row.member_id), detail);
                            continue;
                        }
                        good.push((row.piece_index, data));
                    }
                    Err(detail) => {
                        report.finding("deep", None, Some(&id), Some(&row.member_id), detail);
                    }
                }
            }
            if rows.len() >= 4 && good.len() >= 4 {
                let slices: Vec<(u8, &[u8])> = good
                    .iter()
                    .map(|(index, data)| (*index, data.as_slice()))
                    .collect();
                match u32::try_from(chunk.size) {
                    Ok(len) => match s3drive_erasure::reconstruct(&slices, len) {
                        Ok(content) => {
                            if let Err(detail) = verify_content(chunk, &content) {
                                report.finding("deep", None, Some(&id), None, detail);
                            }
                        }
                        Err(error) => report.finding(
                            "deep",
                            None,
                            Some(&id),
                            None,
                            format!("reconstruction from {} shards failed: {error}", good.len()),
                        ),
                    },
                    Err(_) => {
                        report.finding("deep", None, Some(&id), None, "chunk size does not fit u32")
                    }
                }
            } else if rows.len() >= 4 {
                report.finding(
                    "deep",
                    None,
                    Some(&id),
                    None,
                    format!(
                        "only {} of {} selected shards verified; the EC read quorum needs 4",
                        good.len(),
                        rows.len()
                    ),
                );
            }
        }
    }
}

async fn read_piece(
    assembly: &Assembly,
    row: &PieceRow,
    cancel: &CancellationToken,
) -> Result<Vec<u8>, String> {
    let member = MemberId::new(row.member_id.clone())
        .map_err(|error| format!("member id {} is unusable: {error}", row.member_id))?;
    let Some(store_member) = assembly.fleet().member(&member) else {
        return Err(format!("member {} is not in this fleet", row.member_id));
    };
    let key = ObjectKey::new(row.physical_key.clone())
        .map_err(|error| format!("piece key {:?}: {error}", row.physical_key))?;
    let outcome = store_member
        .store()
        .get_range(
            GetRangeRequest::new(key, ByteRange::open_ended(0)),
            cancel.clone(),
        )
        .await
        .map_err(|error| format!("piece object could not be read: {error}"))?;
    Ok(outcome.data.to_vec())
}

fn verify_piece_checksum(
    expected: &s3drive_catalog::pool::Checksum,
    data: &[u8],
) -> Result<(), String> {
    let core = expected
        .to_core()
        .map_err(|error| format!("the catalog's piece checksum is not usable: {error}"))?;
    s3drive_chunk::verify_piece_checksum(data, &core)
        .map_err(|error| format!("piece checksum mismatch: {error}"))
}

fn verify_content(chunk: &ChunkRow, content: &[u8]) -> Result<(), String> {
    let digests = s3drive_chunk::compute_chunk_digests(content)
        .map_err(|error| format!("content digest: {error}"))?;
    if u64::from(digests.size) != chunk.size
        || chunk.checksum.to_core().ok().as_ref() != Some(&digests.checksum_wire)
        || digests.block_digests.concat() != chunk.block_digests
    {
        return Err("the content does not match the chunk's checksum or block digests".to_owned());
    }
    Ok(())
}
