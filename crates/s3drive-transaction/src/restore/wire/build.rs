//! Reading a live catalog into the snapshot body.

use s3drive_core::encoding::base64_encode;

use super::{
    ChunkWire, FileWire, GenerationWire, MemberWire, PieceWire, RefWire, SnapshotBody,
    SnapshotRefWire, SnapshotRowWire, encode_body,
};
use crate::errors::TxnError;

/// Build the catalog snapshot body from a live catalog.
///
/// The caller writes the signed envelope around these bytes (`write_catalog_snapshot`).
/// Same compact JSON, same field order, every row validated as it is read so a
/// corrupt local row fails the snapshot instead of poisoning the bucket.
pub(crate) fn build_body(
    catalog: &s3drive_catalog::pool::PoolCatalog,
) -> Result<Vec<u8>, TxnError> {
    catalog.read_with(|conn| -> Result<Vec<u8>, TxnError> {
        let mut members = Vec::new();
        {
            let mut st = conn.prepare(
                "SELECT id, provider, endpoint, region, bucket, prefix, mode, weight,
                        capacity_limit, failure_domain, health, lifecycle, health_at_ms,
                        added_at_ms, detached_at_ms
                   FROM members ORDER BY id ASC",
            )?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                members.push(MemberWire {
                    id: row.get(0)?,
                    provider: row.get(1)?,
                    endpoint: row.get(2)?,
                    region: row.get(3)?,
                    bucket: row.get(4)?,
                    prefix: row.get(5)?,
                    mode: row.get(6)?,
                    weight: row.get(7)?,
                    capacity_limit: row.get(8)?,
                    failure_domain: row.get(9)?,
                    health: row.get(10)?,
                    lifecycle: row.get(11)?,
                    health_at_ms: row.get(12)?,
                    added_at_ms: row.get(13)?,
                    detached_at_ms: row.get(14)?,
                });
            }
        }

        let mut chunks = Vec::new();
        {
            let mut st = conn.prepare(
                "SELECT id, size, checksum, encoding, copies, block_size, block_digests, ready,
                        created_at_ms
                   FROM chunks ORDER BY id ASC",
            )?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                let digests: Vec<u8> = row.get(6)?;
                chunks.push(ChunkWire {
                    id: row.get(0)?,
                    size: row.get(1)?,
                    checksum: row.get(2)?,
                    encoding: row.get(3)?,
                    copies: row.get(4)?,
                    block_size: row.get(5)?,
                    block_digests: base64_encode(&digests),
                    ready: row.get(7)?,
                    created_at_ms: row.get(8)?,
                });
            }
        }

        let mut files = Vec::new();
        {
            let mut st = conn.prepare(
                "SELECT file_key, file_ref, generation, size, chunk_size, manifest_sha256,
                        head_etag, state, created_at_ms, modified_at_ms, deleted_at_ms
                   FROM chunk_files ORDER BY file_key ASC",
            )?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                files.push(FileWire {
                    file_key: row.get(0)?,
                    file_ref: row.get(1)?,
                    generation: row.get(2)?,
                    size: row.get(3)?,
                    chunk_size: row.get(4)?,
                    manifest_sha256: row.get(5)?,
                    head_etag: row.get(6)?,
                    state: row.get(7)?,
                    created_at_ms: row.get(8)?,
                    modified_at_ms: row.get(9)?,
                    deleted_at_ms: row.get(10)?,
                });
            }
        }

        let mut generations = Vec::new();
        {
            let mut st = conn.prepare(
                "SELECT file_key, generation, manifest_key, manifest_sha256, size, chunk_size,
                        chunk_count, parent_generation, created_at_ms
                   FROM chunk_generations ORDER BY file_key ASC, generation ASC",
            )?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                generations.push(GenerationWire {
                    file_key: row.get(0)?,
                    generation: row.get(1)?,
                    manifest_key: row.get(2)?,
                    manifest_sha256: row.get(3)?,
                    size: row.get(4)?,
                    chunk_size: row.get(5)?,
                    chunk_count: row.get(6)?,
                    parent_generation: row.get(7)?,
                    created_at_ms: row.get(8)?,
                });
            }
        }

        let mut refs = Vec::new();
        {
            let mut st = conn.prepare(
                "SELECT file_key, generation, chunk_index, chunk_id, size, checksum, encoding,
                        blocks_digest
                   FROM chunk_refs ORDER BY file_key ASC, generation ASC, chunk_index ASC",
            )?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                refs.push(RefWire {
                    file_key: row.get(0)?,
                    generation: row.get(1)?,
                    chunk_index: row.get(2)?,
                    chunk_id: row.get(3)?,
                    size: row.get(4)?,
                    checksum: row.get(5)?,
                    encoding: row.get(6)?,
                    blocks_digest: row.get(7)?,
                });
            }
        }

        let mut pieces = Vec::new();
        {
            let mut st = conn.prepare(
                "SELECT chunk_id, piece_index, role, member_id, physical_key, key_digest,
                        endpoint_fingerprint, checksum, member_etag, member_size, state,
                        verified_at_ms, written_at_ms
                   FROM chunk_pieces ORDER BY chunk_id ASC, piece_index ASC, member_id ASC",
            )?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                pieces.push(PieceWire {
                    chunk_id: row.get(0)?,
                    piece_index: row.get(1)?,
                    role: row.get(2)?,
                    member_id: row.get(3)?,
                    physical_key: row.get(4)?,
                    key_digest: row.get(5)?,
                    endpoint_fingerprint: row.get(6)?,
                    checksum: row.get(7)?,
                    member_etag: row.get(8)?,
                    member_size: row.get(9)?,
                    state: row.get(10)?,
                    verified_at_ms: row.get(11)?,
                    written_at_ms: row.get(12)?,
                });
            }
        }

        let mut snapshots = Vec::new();
        {
            let mut st = conn.prepare(
                "SELECT id, name, state, record_key, created_at_ms
                   FROM chunk_snapshots ORDER BY id ASC",
            )?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                snapshots.push(SnapshotRowWire {
                    id: row.get(0)?,
                    name: row.get(1)?,
                    state: row.get(2)?,
                    record_key: row.get(3)?,
                    created_at_ms: row.get(4)?,
                });
            }
        }

        let mut snapshot_refs = Vec::new();
        {
            let mut st = conn.prepare(
                "SELECT snapshot_id, file_key, generation, manifest_sha256
                   FROM chunk_snapshot_refs ORDER BY snapshot_id ASC, file_key ASC",
            )?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                snapshot_refs.push(SnapshotRefWire {
                    snapshot_id: row.get(0)?,
                    file_key: row.get(1)?,
                    generation: row.get(2)?,
                    manifest_sha256: row.get(3)?,
                });
            }
        }

        let body = SnapshotBody {
            files,
            generations,
            refs,
            chunks,
            pieces,
            members,
            snapshots,
            snapshot_refs,
        };
        encode_body(&body)
    })
}
