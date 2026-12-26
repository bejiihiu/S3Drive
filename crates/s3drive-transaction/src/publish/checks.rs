//! Pre-flight checks and refusals of the publish protocol: request/manifest
//! validation, control record and catalog row agreement, head decision and
//! the abort/behind classification.

use s3drive_catalog::pool::{FilesError, NewChunkRef, PoolCatalog, chunk_get, shown};
use s3drive_core::Etag;
use s3drive_manifest::{FileRef, HeadRecord, Manifest};
use tokio_util::sync::CancellationToken;

use crate::MAX_MANIFEST_BYTES;
use crate::commit::abort_txn;
use crate::control::ChunkControlPlane;
use crate::errors::{ControlError, TxnError};
use crate::records::{TxnRecord, TxnState};
use crate::validate::sha256_hex;

use super::PublishRequest;
use super::payload::refs_from_manifest;

/// The validated shape of a publish request: everything derived before any
/// control-plane call.
pub(super) struct Validated {
    pub(super) new_generation: u64,
    pub(super) manifest: Manifest,
    pub(super) manifest_key: String,
    pub(super) manifest_sha256: String,
    pub(super) refs: Vec<NewChunkRef>,
    pub(super) committed_at_ms: i64,
}

/// Fail fast when the caller's token already fired.
pub(super) fn ensure_cancel(cancel: &CancellationToken) -> Result<(), TxnError> {
    if cancel.is_cancelled() {
        Err(ControlError::Cancelled.into())
    } else {
        Ok(())
    }
}

/// Validate the request and the manifest bytes and derive the catalog refs.
pub(super) fn validate_request(
    plane: &ChunkControlPlane,
    req: &PublishRequest<'_>,
) -> Result<Validated, TxnError> {
    let new_generation =
        req.base_generation
            .checked_add(1)
            .ok_or_else(|| TxnError::InvalidRequest {
                reason: "the generation counter is at its ceiling".to_owned(),
            })?;
    s3drive_catalog::pool::validate_file_key(req.file_key)?;
    if *req.file_ref != FileRef::of_key(req.file_key) {
        return Err(TxnError::InvalidRequest {
            reason: "file_ref is not blake3(file_key)".to_owned(),
        });
    }
    let manifest = Manifest::decode(req.manifest_bytes, MAX_MANIFEST_BYTES)?;
    if manifest.file_ref != *req.file_ref {
        return Err(TxnError::InvalidRequest {
            reason: "the manifest names another file".to_owned(),
        });
    }
    if manifest.generation != new_generation {
        return Err(TxnError::InvalidRequest {
            reason: format!(
                "the manifest is generation {}, not {new_generation}",
                manifest.generation
            ),
        });
    }
    let expected_parent = if req.base_generation > 0 {
        Some(req.base_generation)
    } else {
        None
    };
    if manifest.parent_generation != expected_parent {
        return Err(TxnError::InvalidRequest {
            reason: format!(
                "the manifest's parent_generation {:?} is not {expected_parent:?}",
                manifest.parent_generation
            ),
        });
    }
    let refs = refs_from_manifest(&manifest)?;
    let committed_at_ms = i64::try_from(req.now_ms).map_err(|_| TxnError::InvalidRequest {
        reason: format!("now_ms {} does not fit a timestamp", req.now_ms),
    })?;
    let manifest_key = plane.manifest_key(req.file_ref, new_generation);
    let manifest_sha256 = sha256_hex(req.manifest_bytes);
    Ok(Validated {
        new_generation,
        manifest,
        manifest_key,
        manifest_sha256,
        refs,
        committed_at_ms,
    })
}

/// Pre-flight check of the manifest's refs against the catalog: every ref has
/// to name a ready chunk row that agrees on size, checksum and encoding, and
/// the ref set itself has to be the shape `commit_generation` accepts (dense
/// unique indices, non-zero sizes, 64-hex anchors). The head is published
/// before the local commit, so a manifest the commit would refuse must be
/// stopped here — nothing is published after this refusal.
pub(super) fn check_manifest_chunks(
    catalog: &PoolCatalog,
    file_key: &str,
    refs: &[NewChunkRef],
) -> Result<(), TxnError> {
    let invalid = |reason: String| {
        TxnError::Files(FilesError::InvalidRef {
            file_key: shown(file_key),
            reason,
        })
    };
    catalog.read_with(|conn| -> Result<(), TxnError> {
        let count = refs.len() as u64;
        let mut seen_index = vec![false; refs.len()];
        let mut seen_chunks = std::collections::HashSet::new();
        for reference in refs {
            if reference.chunk_index >= count {
                return Err(invalid(format!(
                    "chunk_index {} is outside 0..{count}",
                    reference.chunk_index
                )));
            }
            let slot = &mut seen_index[reference.chunk_index as usize];
            if *slot {
                return Err(invalid(format!(
                    "chunk_index {} appears twice",
                    reference.chunk_index
                )));
            }
            *slot = true;
            if reference.size == 0 {
                return Err(invalid(format!(
                    "chunk {} has size zero",
                    reference.chunk_id
                )));
            }
            if !seen_chunks.insert(reference.chunk_id.clone()) {
                return Err(invalid(format!(
                    "chunk {} is referenced more than once",
                    reference.chunk_id
                )));
            }
            if s3drive_catalog::pool::validate_hex64("blocks_digest", &reference.blocks_digest)
                .is_err()
            {
                return Err(invalid(format!(
                    "chunk {} has a blocks_digest that is not 64 lowercase hex",
                    reference.chunk_id
                )));
            }
            let chunk = chunk_get(conn, &reference.chunk_id)
                .map_err(TxnError::Catalog)?
                .ok_or_else(|| {
                    TxnError::Files(FilesError::ChunkNotFound(reference.chunk_id.clone()))
                })?;
            if reference.size != chunk.size {
                return Err(invalid(format!(
                    "chunk {} is {} bytes in the catalog, the ref says {}",
                    reference.chunk_id, chunk.size, reference.size
                )));
            }
            if reference.checksum != chunk.checksum {
                return Err(invalid(format!(
                    "chunk {} checksum disagrees with the chunks row",
                    reference.chunk_id
                )));
            }
            if reference.encoding != chunk.encoding {
                return Err(invalid(format!(
                    "chunk {} encoding disagrees with the chunks row",
                    reference.chunk_id
                )));
            }
            if !chunk.ready {
                return Err(invalid(format!(
                    "chunk {} is not ready; only a verified chunk can back a head",
                    reference.chunk_id
                )));
            }
        }
        Ok(())
    })
}

/// The control transaction record must name this file/generation and, when it
/// already names a manifest, must name ours.
pub(super) fn check_control_record(
    record: &TxnRecord,
    req: &PublishRequest<'_>,
    new_generation: u64,
    manifest_sha256: &str,
) -> Result<(), TxnError> {
    if record.file_key != req.file_key
        || record.file_ref != *req.file_ref
        || record.base_generation != req.base_generation
        || record.new_generation != new_generation
    {
        return Err(TxnError::InvalidRequest {
            reason: format!(
                "control transaction record {} names another file or generation",
                record.id
            ),
        });
    }
    if let Some(stored) = record.manifest_sha256.as_deref()
        && stored != manifest_sha256
    {
        return Err(TxnError::PreconditionFailed {
            reason: format!(
                "control transaction record {} already names manifest {stored}",
                record.id
            ),
        });
    }
    if record.state == TxnState::Complete && record.manifest_sha256.is_none() {
        return Err(TxnError::PreconditionFailed {
            reason: format!(
                "control transaction record {} is complete but names no manifest",
                record.id
            ),
        });
    }
    Ok(())
}

/// The catalog transaction row must name this file/generation/chunk profile,
/// carry the same manifest digest when it has one, and be at a state that can
/// legally reach `complete` (verify, commit or already complete for a replay).
pub(super) fn check_catalog_txn(
    row: &s3drive_catalog::pool::model::ChunkTxnRow,
    req: &PublishRequest<'_>,
    manifest: &Manifest,
    new_generation: u64,
    manifest_sha256: &str,
) -> Result<(), TxnError> {
    if row.file_key != req.file_key
        || row.file_ref.as_str() != req.file_ref.as_str()
        || row.base_generation != req.base_generation
        || row.new_generation != new_generation
    {
        return Err(TxnError::InvalidRequest {
            reason: format!("transaction {} names another file or generation", row.id),
        });
    }
    if row.chunk_size != manifest.chunk_size {
        return Err(TxnError::InvalidRequest {
            reason: format!(
                "transaction {} was opened with chunk_size {}, the manifest says {}",
                row.id, row.chunk_size, manifest.chunk_size
            ),
        });
    }
    if let Some(stored) = row.manifest_sha256.as_deref()
        && stored != manifest_sha256
    {
        return Err(TxnError::PreconditionFailed {
            reason: format!(
                "transaction {} already names manifest {stored}, not {manifest_sha256}",
                row.id
            ),
        });
    }
    match our_state(row.state) {
        TxnState::Aborted => Err(TxnError::Aborted { id: row.id.clone() }),
        TxnState::Complete => {
            if row.manifest_sha256.as_deref() == Some(manifest_sha256) {
                Ok(())
            } else {
                Err(TxnError::PreconditionFailed {
                    reason: format!("transaction {} is complete with another manifest", row.id),
                })
            }
        }
        TxnState::Verify | TxnState::Commit => Ok(()),
        state => {
            // prepare / generate / upload: commit does not follow those
            let _ = state.advance(TxnState::Commit)?;
            Ok(())
        }
    }
}

fn our_state(state: s3drive_catalog::pool::model::TxnState) -> TxnState {
    use s3drive_catalog::pool::model::TxnState as Catalog;
    match state {
        Catalog::Prepare => TxnState::Prepare,
        Catalog::Generate => TxnState::Generate,
        Catalog::Upload => TxnState::Upload,
        Catalog::Verify => TxnState::Verify,
        Catalog::Commit => TxnState::Commit,
        Catalog::Complete => TxnState::Complete,
        Catalog::Aborted => TxnState::Aborted,
    }
}

/// What the head step will do: the head is already ours (adopt its etag), or
/// we publish it with `prev` (`None` = `CreateNew`).
pub(super) enum HeadAction {
    Already(Etag),
    Publish(Option<Etag>),
}

fn head_is_ours(head: &HeadRecord, current: &HeadRecord) -> bool {
    current.file_ref == head.file_ref
        && current.epoch == head.epoch
        && current.generation == head.generation
        && !current.deleted
        && current.manifest_sha256 == head.manifest_sha256
        && current.size == head.size
}

/// Decide the head step from the pre-flight read; a foreign head or a moved
/// generation is a conflict, a vanished head is a precondition failure.
pub(super) fn decide_head(
    head: &HeadRecord,
    req: &PublishRequest<'_>,
    current: Option<&(HeadRecord, Etag)>,
) -> Result<HeadAction, TxnError> {
    let conflict = |current: u64| TxnError::Conflict {
        file_key: req.file_key.to_owned(),
        base: req.base_generation,
        current,
    };
    match current {
        Some((cur, etag)) if head_is_ours(head, cur) => Ok(HeadAction::Already(etag.clone())),
        Some((cur, etag)) => match req.prev_head_etag {
            Some(prev) => {
                if prev != etag {
                    if cur.generation == req.base_generation {
                        return Err(TxnError::PreconditionFailed {
                            reason: "the head etag moved since PREPARE".to_owned(),
                        });
                    }
                    return Err(conflict(cur.generation));
                }
                if cur.generation != req.base_generation {
                    return Err(conflict(cur.generation));
                }
                Ok(HeadAction::Publish(Some(etag.clone())))
            }
            None => Err(conflict(cur.generation)),
        },
        None => match req.prev_head_etag {
            Some(_) => Err(TxnError::PreconditionFailed {
                reason: "the head vanished between PREPARE and COMMIT".to_owned(),
            }),
            None => Ok(HeadAction::Publish(None)),
        },
    }
}

/// Explicit refusals abort the transaction on both planes; an unreachable
/// control member leaves it at `commit` for recovery.
pub(super) async fn abort_explicit(
    catalog: &mut PoolCatalog,
    plane: &ChunkControlPlane,
    txn_id: &str,
    control: Option<(&TxnRecord, &Etag)>,
    now_ms: u64,
    cancel: &CancellationToken,
) {
    let _ = abort_txn(catalog, txn_id, now_ms);
    if let Some((record, etag)) = control {
        let mut rec = record.clone();
        if !rec.state.is_terminal() && rec.state.can_transition(TxnState::Aborted) {
            rec.state = TxnState::Aborted;
            if let Ok(stamp) = i64::try_from(now_ms) {
                rec.updated_at_ms = stamp;
            }
            let _ = plane.write_txn(&rec, Some(etag), cancel.clone()).await;
        }
    }
}

pub(super) fn control_refusal_is_explicit(error: &ControlError) -> bool {
    matches!(
        error,
        ControlError::ManifestCollision { .. }
            | ControlError::PreconditionFailed { .. }
            | ControlError::StaleEpoch { .. }
            | ControlError::Corrupt { .. }
            | ControlError::TooLarge { .. }
            | ControlError::InvalidKey { .. }
            | ControlError::FormatTooNew { .. }
            | ControlError::Manifest(_)
            | ControlError::AlreadyExists { .. }
            | ControlError::RecordExists { .. }
            | ControlError::UnexpectedKey { .. }
    )
}

pub(super) fn explicit_txn_error(error: &TxnError) -> bool {
    match error {
        TxnError::Aborted { .. }
        | TxnError::IllegalTransition { .. }
        | TxnError::PreconditionFailed { .. }
        | TxnError::Conflict { .. }
        | TxnError::UnknownTxn { .. } => true,
        TxnError::Control(error) => control_refusal_is_explicit(error),
        _ => false,
    }
}

/// A journal append that could not reach the control member, was cancelled, or
/// found the chain not yet ready is "behind", not a failed commit. A forked or
/// tampered chain is not behind and is reported as an error.
pub(super) fn journal_failure_is_behind(error: &ControlError) -> bool {
    matches!(
        error,
        ControlError::Storage(_)
            | ControlError::Cancelled
            | ControlError::PreconditionFailed { .. }
            | ControlError::NotFound { .. }
    )
}
