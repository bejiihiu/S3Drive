//! Planning one chunk write: member candidates from the fleet and the ledger,
//! piece placement with failure-domain separation, admission per piece, and
//! the piece bytes with their digests.
//!
//! Everything here is pure once the catalog rows are read: placement sees a
//! candidate list of plain facts, admission sees the same capacity view, and no
//! lock, transaction or member call is held across the steps. The caller then
//! takes one short catalog transaction for the reserves and intents, and only
//! after that talks to members.

use std::collections::{BTreeMap, HashSet};

use bytes::Bytes;
use s3drive_capacity::{
    CapacityView, MemberCapacity, PoolLimits, PoolMember, admit_piece, footprint, free_of,
    member_total,
};
use s3drive_catalog::pool::ledger::MemberCapacityRow;
use s3drive_fleet::Fleet;
use s3drive_manifest::{ChunkId, Digest32, Protection};
use s3drive_pool::{
    FailureDomain, MemberId, MemberSpec, PieceCandidate, PiecePlacement, PiecePlacementRequest,
    PieceRole, WriteShape, member_max_object_bytes,
};

use s3drive_core::Checksum;

use crate::digests::{ChunkDigests, piece_checksum, shard_digest};
use crate::errors::ChunkError;
use crate::piece_write::derive::{member_endpoint_fingerprint, piece_key_digest};
use crate::piece_write::error::PieceWriteError;
use crate::piece_write::types::ChunkWrite;

/// Map the adapter's conditional-write answer to the placement vocabulary.
fn pool_writes(
    writes: s3drive_storage::ConditionalWriteSupport,
) -> s3drive_pool::ConditionalWriteSupport {
    match writes {
        s3drive_storage::ConditionalWriteSupport::Confirmed => {
            s3drive_pool::ConditionalWriteSupport::Confirmed
        }
        s3drive_storage::ConditionalWriteSupport::Unavailable => {
            s3drive_pool::ConditionalWriteSupport::Unavailable
        }
        s3drive_storage::ConditionalWriteSupport::Unknown => {
            s3drive_pool::ConditionalWriteSupport::Unknown
        }
    }
}

/// One member as this write sees it: the pool spec, the declared failure
/// domain, and the candidate facts the chooser scores.
pub(super) struct CandidateEntry {
    pub(super) spec: MemberSpec,
    pub(super) domain: FailureDomain,
}

/// Every candidate the chooser may pick from, plus the capacity view admission
/// asks against. Entries are kept by member id for the post-placement lookup.
pub(super) struct CandidateSet {
    pub(super) view: CapacityView,
    pub(super) candidates: Vec<PieceCandidate>,
    pub(super) entries: BTreeMap<MemberId, CandidateEntry>,
}

/// One piece ready to be reserved, intended, uploaded and verified.
#[derive(Debug, Clone)]
pub(super) struct PlannedPiece {
    pub(super) piece_index: u8,
    pub(super) role: PieceRole,
    pub(super) member: MemberId,
    pub(super) physical_key: String,
    pub(super) key_digest: String,
    pub(super) endpoint_fingerprint: String,
    pub(super) bytes: Bytes,
    pub(super) checksum: Checksum,
    pub(super) digest: Digest32,
    pub(super) capacity_limit: Option<u64>,
}

/// Build the candidate facts from the pool document, the fleet's observed
/// member state and the catalog's capacity rows.
///
/// A member the fleet lacks is refused; a member with no capacity row yet
/// still appears with zeros and zero room (the catalog has not synced it), so
/// placement will not pick it and the reserve would refuse it anyway.
pub(super) fn build_candidates(
    fleet: &Fleet,
    capacities: &[MemberCapacityRow],
    limits: &PoolLimits,
) -> Result<CandidateSet, PieceWriteError> {
    let pool = fleet.pool();
    let mut view_members = Vec::new();
    let mut candidates = Vec::new();
    let mut entries = BTreeMap::new();

    for spec in pool.members.iter() {
        let Some(store) = fleet.member(&spec.id) else {
            return Err(PieceWriteError::MissingMember {
                member: spec.id.clone(),
            });
        };
        let health = store.health();
        let lifecycle = store.lifecycle();
        let mut capacity = capacities
            .iter()
            .find(|row| row.member_id == spec.id.as_str())
            .and_then(MemberCapacityRow::as_capacity)
            .unwrap_or_else(|| MemberCapacity::new(spec.id.clone()));
        // quota mode reads the configured ceiling; virtual mode falls back to
        // the pool limit through `member_total`. The catalog row does not carry
        // a provider total, so provider mode refuses here (`None` -> zero free).
        capacity.limit = spec.capacity_limit;
        let free = free_of(&capacity, limits);
        let total = member_total(&capacity, limits);
        let domain = FailureDomain::derive(spec);
        // both the document and the adapter have to confirm conditional writes:
        // pieces are CreateNew and a member that ignores the header must never
        // be a candidate.
        let conditional_writes = if spec.conditional_writes.is_confirmed() {
            pool_writes(store.capabilities().conditional_writes)
        } else {
            spec.conditional_writes
        };
        candidates.push(PieceCandidate {
            id: spec.id.clone(),
            health,
            lifecycle,
            failure_domain: domain.clone(),
            free,
            total,
            weight: spec.weight,
            // nothing measures latency yet; a pool asking for latency-aware is
            // refused when it loads, so this stays honest
            latency_ema_micros: None,
            cost_micros_per_gib_month: spec
                .cost
                .has_figures()
                .then_some(spec.cost.storage_per_gib_month_micros),
            max_object_bytes: member_max_object_bytes(spec, WriteShape::default()),
            multipart: spec.supports_multipart,
            conditional_writes,
        });
        view_members.push(PoolMember::new(capacity, health, lifecycle));
        entries.insert(
            spec.id.clone(),
            CandidateEntry {
                spec: spec.clone(),
                domain,
            },
        );
    }

    Ok(CandidateSet {
        view: CapacityView::new(limits.clone(), view_members),
        candidates,
        entries,
    })
}

/// Place every piece of the chunk, check admission, then encode the bytes and
/// compute each piece's digest.
///
/// Raw single: one primary call. Mirror-2: primary, then a replica with the
/// primary's domain excluded. EC 4+2: six shard calls, each excluding every
/// domain already taken by an earlier shard, and the six chosen domains are
/// re-checked to be distinct after the loop (a chooser that ignores the
/// exclusions is a refusal, not five domains of redundancy).
pub(super) fn place_pieces(
    placement: &dyn PiecePlacement,
    chunk: &ChunkWrite<'_>,
    digests: &ChunkDigests,
    protection: Protection,
    candidates: &CandidateSet,
    pool: &s3drive_pool::Pool,
) -> Result<Vec<PlannedPiece>, PieceWriteError> {
    let len = chunk.content.len() as u64;
    let measured = footprint(len, protection)?;
    let sizes = measured.piece_sizes();
    let shapes: Vec<(u8, PieceRole, Option<u8>, u64)> = match protection {
        Protection::Single => vec![(0, PieceRole::Primary, None, len)],
        Protection::Mirror2 => vec![
            (0, PieceRole::Primary, None, len),
            (0, PieceRole::Replica, None, len),
        ],
        Protection::Ec42 => (0..s3drive_erasure::SHARDS)
            .map(|shard| {
                let index = usize::from(shard);
                (
                    shard,
                    PieceRole::Shard,
                    Some(shard),
                    sizes.get(index).copied().unwrap_or_default(),
                )
            })
            .collect(),
    };
    if shapes.iter().any(|(_, _, _, size)| *size == 0) {
        return Err(ChunkError::Chunking("a piece cannot carry zero bytes".to_owned()).into());
    }

    let chunk_hex = chunk.chunk_id.to_hex();
    let mut excluded: Vec<FailureDomain> = Vec::new();
    let mut domains: HashSet<FailureDomain> = HashSet::new();
    let mut placed = Vec::with_capacity(shapes.len());

    for (piece_index, role, shard, size) in shapes {
        let mut request = PiecePlacementRequest::new(&chunk_hex, role, piece_index, size)
            .with_strategy(pool.placement.default_strategy)
            .with_exclude_domains(excluded.clone());
        if let Some(path) = chunk.path {
            request = request.with_path(path);
        }
        let physical_key = request
            .piece_key()
            .map_err(s3drive_pool::PlacementError::from)?;
        let decision = placement.choose_piece(&request, &candidates.candidates)?;
        let Some(entry) = candidates.entries.get(&decision.member) else {
            return Err(PieceWriteError::UnexpectedMember {
                chunk_id: chunk.chunk_id.clone(),
                piece_index,
                member: decision.member.as_str().to_owned(),
            });
        };
        let domain = entry.domain.clone();
        if excluded.iter().any(|taken| taken.same_domain(&domain)) {
            return Err(PieceWriteError::DomainExcluded {
                chunk_id: chunk.chunk_id.clone(),
                piece_index,
                domain: domain.key(),
            });
        }
        if !domains.insert(domain.clone()) {
            return Err(PieceWriteError::DuplicateDomain {
                chunk_id: chunk.chunk_id.clone(),
                piece_index,
                domain: domain.key(),
            });
        }
        // admission is per piece against the same view placement scored: the
        // ledger's room with this member's reserves already applied.
        admit_piece(&candidates.view, Some(&decision.member), size)?;
        excluded.push(domain);
        placed.push((
            piece_index,
            role,
            shard,
            decision.member,
            entry.spec.clone(),
            physical_key.as_str().to_owned(),
        ));
    }

    let mut pieces = Vec::with_capacity(placed.len());
    if matches!(protection, Protection::Ec42) {
        let set = s3drive_erasure::encode(chunk.content).map_err(ChunkError::from)?;
        crate::observe::erasure_encode();
        for (position, (piece_index, role, shard, member, spec, physical_key)) in
            placed.into_iter().enumerate()
        {
            let bytes = Bytes::from(set.shards[position].clone());
            let expected_size = usize::try_from(measured.piece_size(piece_index).unwrap_or(0))
                .unwrap_or(usize::MAX);
            if bytes.len() != expected_size {
                return Err(ChunkError::Integrity {
                    what: format!("shard {piece_index} size"),
                    expected: expected_size.to_string(),
                    actual: bytes.len().to_string(),
                }
                .into());
            }
            let checksum = piece_checksum(&bytes)?;
            let digest = shard_digest(&bytes);
            pieces.push(finish_piece(
                chunk.chunk_id.clone(),
                pool.id.as_str(),
                piece_index,
                role,
                shard,
                member,
                spec,
                physical_key,
                bytes,
                checksum,
                digest,
            ));
        }
    } else {
        let bytes = Bytes::copy_from_slice(chunk.content);
        for (piece_index, role, shard, member, spec, physical_key) in placed {
            pieces.push(finish_piece(
                chunk.chunk_id.clone(),
                pool.id.as_str(),
                piece_index,
                role,
                shard,
                member,
                spec,
                physical_key,
                bytes.clone(),
                digests.checksum_wire.clone(),
                digests.checksum,
            ));
        }
    }
    Ok(pieces)
}

#[allow(clippy::too_many_arguments)]
fn finish_piece(
    chunk_id: ChunkId,
    pool_id: &str,
    piece_index: u8,
    role: PieceRole,
    shard: Option<u8>,
    member: MemberId,
    spec: MemberSpec,
    physical_key: String,
    bytes: Bytes,
    checksum: Checksum,
    digest: Digest32,
) -> PlannedPiece {
    let key_digest = piece_key_digest(&spec, pool_id, &chunk_id, shard);
    let endpoint_fingerprint = member_endpoint_fingerprint(&spec);
    PlannedPiece {
        piece_index,
        role,
        member,
        physical_key,
        key_digest,
        endpoint_fingerprint,
        bytes,
        checksum,
        digest,
        capacity_limit: spec.capacity_limit,
    }
}

/// How many raw copies a protection promises (`chunks.copies`).
pub(super) const fn copies_of(protection: Protection) -> u8 {
    match protection {
        Protection::Single | Protection::Ec42 => 1,
        Protection::Mirror2 => 2,
    }
}
