//! Choosing a member for one piece of a chunk.
//!
//! The piece chooser is the object chooser with two differences: the spread key
//! is the physical chunk key derived from `(chunk_id, shard)` — so EC shards of
//! one chunk spread differently — and a candidate whose failure domain is in
//! `exclude_domains` is dropped as [`Filter::DomainExcluded`] instead of an
//! excluded member id. Everything else (rule resolution over the owning file's
//! path, the integer score, the seven strategies, the tie-break, determinism)
//! is the shared implementation in [`crate::engine`].
//!
//! [`Filter::DomainExcluded`]: s3drive_pool::Filter::DomainExcluded

use s3drive_pool::{
    PieceCandidate, PieceDecision, PiecePlacement, PiecePlacementRequest, PlacementError,
};

use crate::engine::PlacementEngine;
use crate::filter::apply_piece_filters;

impl PlacementEngine {
    /// Choose one member for one piece of a chunk.
    ///
    /// The chunk id and piece index are validated before any rule or filter
    /// runs: a malformed id or an out-of-range shard is
    /// [`PlacementError::InvalidChunkKey`], never a panic and never a guessed
    /// key. `considered` is the candidate count; `candidates` is how many were
    /// scored (`cost-aware` counts only the priced ones).
    pub fn choose_piece(
        &self,
        request: &PiecePlacementRequest<'_>,
        candidates: &[PieceCandidate],
    ) -> Result<PieceDecision, PlacementError> {
        let considered = u16::try_from(candidates.len()).unwrap_or(u16::MAX);
        let key = request.piece_key()?;
        let resolution = self.resolve_path(request.path, request.strategy)?;
        let (report, survivors) =
            apply_piece_filters(request, resolution.affinity.as_ref(), candidates);
        if survivors.is_empty() {
            return Err(PlacementError::NoCandidate {
                reason: report.mask(),
                considered,
            });
        }
        let (winner, candidates_scored) = self.select(
            &resolution,
            key.as_str(),
            considered,
            report.mask(),
            &survivors,
        )?;
        Ok(PieceDecision {
            member: winner.id.clone(),
            strategy: resolution.strategy,
            rule: resolution.rule,
            candidates: candidates_scored,
            considered,
        })
    }
}

impl PiecePlacement for PlacementEngine {
    fn choose_piece(
        &self,
        request: &PiecePlacementRequest<'_>,
        candidates: &[PieceCandidate],
    ) -> Result<PieceDecision, PlacementError> {
        PlacementEngine::choose_piece(self, request, candidates)
    }
}
