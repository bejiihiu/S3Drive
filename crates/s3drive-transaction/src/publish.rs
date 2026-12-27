//! The publish protocol: immutable manifest, conditional head, one local
//! catalog transaction, then the control settle and the `file-commit` journal
//! record.
//!
//! Order (design §5.3.2 step 5, §5.4):
//!
//! 1. validate the request and the manifest bytes, and derive the catalog refs
//!    from the manifest (the manifest is the source of truth: what gets put
//!    under the manifest key is what names the refs);
//! 2. pre-flight reads: the file row, the transaction row, the control
//!    transaction record and the head; a moved generation or a foreign head is
//!    a conflict, and an explicit refusal aborts the transaction on both
//!    planes before any control write;
//! 3. `put_manifest` (`CreateNew`, identical bytes adopt, different bytes are
//!    [`ControlError::ManifestCollision`]);
//! 4. local short transaction: transaction row `verify -> commit` with the
//!    manifest key and digest; control record moves to `commit` when its FSM
//!    allows it (a record still behind is left for recovery — the catalog row
//!    is the authoritative FSM);
//! 5. `publish_head` with `CreateNew` (no head yet) or `If-Match(prev etag)`;
//!    a head that is already ours (lost answer, crash before local commit) is
//!    adopted instead of rewritten; a condition failure is a conflict, the
//!    transaction is aborted and nothing local is applied;
//! 6. one catalog `IMMEDIATE` transaction: [`crate::commit::commit_transaction`]
//!    runs `commit_generation` and moves the transaction row to `complete`
//!    together, bumping `pool_state.seq` once;
//! 7. best-effort: control record `complete`; the `file-commit` journal record
//!    at the bumped seq via `append_journal_at` (retry-safe). A journal that
//!    cannot be appended (control member unreachable, cancelled, seq not yet
//!    following) is reported as [`JournalSync::Behind`] and the commit still
//!    stands; a forked chain or tampered chain is a hard refusal.
//!
//! The payload and manifest -> refs conversion live in `publish::payload`, the
//! pre-flight checks in `publish::checks`.

use s3drive_catalog::pool::{FileRef as CatalogFileRef, GenerationCommit, PoolCatalog, file_get};
use s3drive_core::Etag;
use s3drive_manifest::{FileRef, HEAD_FORMAT_VERSION, HeadRecord};
use tokio_util::sync::CancellationToken;

use crate::commit::{TxnComplete, abort_txn, commit_transaction, mark_txn_commit_in, txn_get};
use crate::control::ChunkControlPlane;
use crate::errors::{ControlError, TxnError};
use crate::records::{JournalKind, TxnState};
use crate::state::{TxnStateTransition, check_base_generation};

mod checks;
mod payload;

use checks::{
    HeadAction, Validated, abort_explicit, check_catalog_txn, check_control_record,
    check_manifest_chunks, control_refusal_is_explicit, decide_head, ensure_cancel,
    explicit_txn_error, journal_failure_is_behind, validate_request,
};
pub use payload::{
    FILE_COMMIT_PAYLOAD_FORMAT, FILE_DELETE_PAYLOAD_FORMAT, FileCommitPayload, FileDeletePayload,
    SNAPSHOT_CREATED_PAYLOAD_FORMAT, SNAPSHOT_DELETED_PAYLOAD_FORMAT, SnapshotCreatedPayload,
    SnapshotCreatedRef, SnapshotDeletedPayload, refs_from_manifest,
};

/// Everything the publish protocol needs for one generation commit.
#[derive(Debug, Clone, Copy)]
pub struct PublishRequest<'a> {
    /// The transaction this commit belongs to (catalog row + control record).
    pub txn_id: &'a str,
    /// The logical file key the fs layer uses.
    pub file_key: &'a str,
    /// `blake3(file_key)`.
    pub file_ref: &'a FileRef,
    /// The generation the transaction expects to replace.
    pub base_generation: u64,
    /// Etag of the head the transaction expects to replace: `None` when no
    /// head existed at PREPARE (first generation or a vanished head).
    pub prev_head_etag: Option<&'a Etag>,
    /// The canonical CBOR manifest bytes for `base_generation + 1`.
    pub manifest_bytes: &'a [u8],
    /// When the commit happens, ms since the Unix epoch.
    pub now_ms: u64,
}

/// Did the `file-commit` journal record make it onto the control chain?
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JournalSync {
    /// The record was appended (or adopted on a retry) at the bumped seq.
    Appended,
    /// The control chain was not reachable or not ready; the local commit
    /// stands and the record is owed. Recovery / close retries it.
    Behind,
}

/// What one successful publish leaves behind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishOutcome {
    /// The logical key that was committed.
    pub file_key: String,
    /// The generation created (`base_generation + 1`).
    pub generation: u64,
    /// The revision the store spells: `c<generation>-<sha16>`.
    pub revision: String,
    /// Control-plane key of the immutable manifest.
    pub manifest_key: String,
    /// SHA-256 of the manifest bytes (64 lowercase hex).
    pub manifest_sha256: String,
    /// ETag the head record landed at.
    pub head_etag: String,
    /// `pool_state.seq` after the local commit.
    pub seq: u64,
    /// Was this the exact same commit already recorded (retry/replay)?
    pub replayed: bool,
    /// Whether the `file-commit` journal record is on the control chain.
    pub journal: JournalSync,
}

/// Publish one generation: manifest, head, local catalog commit, control
/// settle and journal record.
///
/// The local catalog is `&mut` because one pool has one writer connection;
/// nothing here holds the borrow across an await.
///
/// # Errors
///
/// [`TxnError::Conflict`] when the file moved past `base_generation` or the
/// head is foreign; [`TxnError::PreconditionFailed`] for a head that vanished
/// or a condition that no longer holds; [`TxnError::IllegalTransition`] /
/// [`TxnError::Aborted`] for a transaction row that is not at COMMIT-able
/// state; [`TxnError::InvalidRequest`] / [`TxnError::Manifest`] for a request
/// or manifest that does not match the transaction; [`TxnError::Control`] for
/// control-plane refusals (a commit is not applied on any pre-head refusal; a
/// storage failure after the manifest/head publish leaves the transaction at
/// `commit` for recovery); [`TxnError::Files`] for the local commit's own
/// refusals (the head is already published then — recovery rolls forward).
pub async fn publish(
    catalog: &mut PoolCatalog,
    plane: &ChunkControlPlane,
    req: &PublishRequest<'_>,
    cancel: CancellationToken,
) -> Result<PublishOutcome, TxnError> {
    ensure_cancel(&cancel)?;

    // 1. request shape and manifest (no side effects yet; a refusal aborts the
    //    transaction row so it cannot be left active).
    let shape = match validate_request(plane, req) {
        Ok(shape) => shape,
        Err(error) => {
            let _ = abort_txn(catalog, req.txn_id, req.now_ms);
            return Err(error);
        }
    };
    let Validated {
        new_generation,
        manifest,
        manifest_key,
        manifest_sha256,
        refs,
        committed_at_ms,
    } = shape;

    // 2. pre-flight reads: catalog file row + transaction row.
    let (file_row, txn_row) = catalog.read_with(|conn| -> Result<_, TxnError> {
        let file = file_get(conn, req.file_key)?;
        let txn = txn_get(conn, req.txn_id)?.ok_or_else(|| TxnError::UnknownTxn {
            id: req.txn_id.to_owned(),
        })?;
        Ok((file, txn))
    })?;

    // control transaction record
    let (mut control_record, mut control_etag) =
        match plane.read_txn(req.txn_id, cancel.clone()).await {
            Ok(Some(found)) => found,
            Ok(None) => {
                let _ = abort_txn(catalog, req.txn_id, req.now_ms);
                return Err(TxnError::UnknownTxn {
                    id: req.txn_id.to_owned(),
                });
            }
            Err(error) => {
                if control_refusal_is_explicit(&error) {
                    let _ = abort_txn(catalog, req.txn_id, req.now_ms);
                }
                return Err(error.into());
            }
        };

    // request vs control record
    if let Err(error) = check_control_record(&control_record, req, new_generation, &manifest_sha256)
    {
        abort_explicit(
            catalog,
            plane,
            req.txn_id,
            Some((&control_record, &control_etag)),
            req.now_ms,
            &cancel,
        )
        .await;
        return Err(error);
    }

    // request vs catalog transaction row + its FSM state
    if let Err(error) =
        check_catalog_txn(&txn_row, req, &manifest, new_generation, &manifest_sha256)
    {
        if txn_row.state == s3drive_catalog::pool::TxnState::Complete {
            // a complete row with another manifest: a terminal record, nothing
            // to abort or overwrite
            return Err(error);
        }
        abort_explicit(
            catalog,
            plane,
            req.txn_id,
            Some((&control_record, &control_etag)),
            req.now_ms,
            &cancel,
        )
        .await;
        return Err(error);
    }
    if control_record.state == TxnState::Aborted {
        abort_explicit(
            catalog,
            plane,
            req.txn_id,
            Some((&control_record, &control_etag)),
            req.now_ms,
            &cancel,
        )
        .await;
        return Err(TxnError::Aborted {
            id: req.txn_id.to_owned(),
        });
    }

    // file row at base generation (or already at ours: replay / roll-forward)
    let current_generation = file_row.as_ref().map_or(0, |row| row.generation);
    let live = file_row.as_ref().is_some_and(|row| !row.is_deleted());
    let stored_sha = file_row
        .as_ref()
        .and_then(|row| row.manifest_sha256.as_deref());
    let replay_local = current_generation == new_generation
        && live
        && stored_sha == Some(manifest_sha256.as_str());
    if let Err(error) = check_base_generation(
        req.file_key,
        req.base_generation,
        if replay_local {
            req.base_generation
        } else {
            current_generation
        },
    ) {
        abort_explicit(
            catalog,
            plane,
            req.txn_id,
            Some((&control_record, &control_etag)),
            req.now_ms,
            &cancel,
        )
        .await;
        return Err(error);
    }

    // the manifest's refs must name ready chunks that are really in the
    // catalog: the head is the visibility point and must never name a chunk
    // the local commit would refuse
    if let Err(error) = check_manifest_chunks(&*catalog, req.file_key, &refs) {
        abort_explicit(
            catalog,
            plane,
            req.txn_id,
            Some((&control_record, &control_etag)),
            req.now_ms,
            &cancel,
        )
        .await;
        return Err(error);
    }

    // head read + decision
    let head_record = HeadRecord {
        format: HEAD_FORMAT_VERSION,
        epoch: plane.epoch().to_owned(),
        file_ref: req.file_ref.clone(),
        generation: new_generation,
        manifest_key: manifest_key.clone(),
        manifest_sha256: manifest_sha256.clone(),
        size: manifest.size,
        chunk_size: manifest.chunk_size,
        deleted: false,
        committed_at_ms,
    };
    let current_head = match plane.read_head(req.file_ref, cancel.clone()).await {
        Ok(head) => head,
        Err(error) => {
            if control_refusal_is_explicit(&error) {
                abort_explicit(
                    catalog,
                    plane,
                    req.txn_id,
                    Some((&control_record, &control_etag)),
                    req.now_ms,
                    &cancel,
                )
                .await;
            }
            return Err(error.into());
        }
    };
    let head_action = match decide_head(&head_record, req, current_head.as_ref()) {
        Ok(action) => action,
        Err(error) => {
            abort_explicit(
                catalog,
                plane,
                req.txn_id,
                Some((&control_record, &control_etag)),
                req.now_ms,
                &cancel,
            )
            .await;
            return Err(error);
        }
    };

    // 3. immutable manifest (CreateNew; identical bytes adopt)
    let sha = match plane
        .put_manifest(
            req.manifest_bytes,
            req.file_ref,
            new_generation,
            cancel.clone(),
        )
        .await
    {
        Ok(sha) => sha,
        Err(error) => {
            if control_refusal_is_explicit(&error) {
                abort_explicit(
                    catalog,
                    plane,
                    req.txn_id,
                    Some((&control_record, &control_etag)),
                    req.now_ms,
                    &cancel,
                )
                .await;
            }
            return Err(error.into());
        }
    };
    if sha != manifest_sha256 {
        abort_explicit(
            catalog,
            plane,
            req.txn_id,
            Some((&control_record, &control_etag)),
            req.now_ms,
            &cancel,
        )
        .await;
        return Err(TxnError::PreconditionFailed {
            reason: "the control plane stored a manifest with a different sha256".to_owned(),
        });
    }

    // 4. local short transaction: row verify -> commit, manifest key/digest
    if let Err(error) = mark_txn_commit_in(
        catalog,
        req.txn_id,
        &manifest_key,
        &manifest_sha256,
        manifest.size,
        req.now_ms,
    ) {
        if explicit_txn_error(&error) {
            abort_explicit(
                catalog,
                plane,
                req.txn_id,
                Some((&control_record, &control_etag)),
                req.now_ms,
                &cancel,
            )
            .await;
        }
        return Err(error);
    }

    // control record -> commit when its FSM allows it; a record still behind
    // (prepare..upload) is left for recovery
    if control_record.state == TxnState::Verify || control_record.state == TxnState::Commit {
        control_record.state = control_record.state.advance(TxnState::Commit)?;
        control_record.manifest_sha256 = Some(manifest_sha256.clone());
        control_record.size = manifest.size;
        control_record.updated_at_ms = committed_at_ms;
        match plane
            .write_txn(&control_record, Some(&control_etag), cancel.clone())
            .await
        {
            Ok(etag) => control_etag = etag,
            Err(error) => {
                if control_refusal_is_explicit(&error) {
                    abort_explicit(
                        catalog,
                        plane,
                        req.txn_id,
                        Some((&control_record, &control_etag)),
                        req.now_ms,
                        &cancel,
                    )
                    .await;
                }
                return Err(error.into());
            }
        }
    }

    // 5. head publish
    let head_etag = match head_action {
        HeadAction::Already(etag) => etag,
        HeadAction::Publish(prev) => {
            match plane
                .publish_head(&head_record, prev.as_ref(), cancel.clone())
                .await
            {
                Ok(etag) => etag,
                Err(ControlError::PreconditionFailed { reason, .. }) => {
                    let seen = plane
                        .read_head(req.file_ref, cancel.clone())
                        .await
                        .ok()
                        .flatten();
                    abort_explicit(
                        catalog,
                        plane,
                        req.txn_id,
                        Some((&control_record, &control_etag)),
                        req.now_ms,
                        &cancel,
                    )
                    .await;
                    if let Some((head, _)) = seen
                        && (head.generation > req.base_generation
                            || (head.generation == new_generation
                                && head.manifest_sha256 != manifest_sha256))
                    {
                        return Err(TxnError::Conflict {
                            file_key: req.file_key.to_owned(),
                            base: req.base_generation,
                            current: head.generation,
                        });
                    }
                    return Err(TxnError::PreconditionFailed { reason });
                }
                Err(error) => {
                    if control_refusal_is_explicit(&error) {
                        abort_explicit(
                            catalog,
                            plane,
                            req.txn_id,
                            Some((&control_record, &control_etag)),
                            req.now_ms,
                            &cancel,
                        )
                        .await;
                    }
                    return Err(error.into());
                }
            }
        }
    };

    // 6. one catalog transaction: generation + refs + files + txn=complete + seq
    let commit = GenerationCommit {
        file_key: req.file_key.to_owned(),
        file_ref: CatalogFileRef::parse(req.file_ref.as_str())?,
        base_generation: req.base_generation,
        manifest_key: manifest_key.clone(),
        manifest_sha256: manifest_sha256.clone(),
        size: manifest.size,
        chunk_size: manifest.chunk_size,
        head_etag: Some(head_etag.as_str().to_owned()),
        refs,
        now_ms: req.now_ms,
    };
    let txn_complete = TxnComplete {
        txn_id: req.txn_id,
        control_etag: Some(head_etag.as_str()),
        now_ms: req.now_ms,
    };
    // an error here happens after the head is out: leave the row at `commit`,
    // recovery (or a retry of publish) rolls the local side forward
    let outcome = commit_transaction(catalog, commit, &txn_complete)?;

    // 7. control settle (best effort) + journal record at the bumped seq
    if control_record.state == TxnState::Commit {
        control_record.state = TxnState::Complete;
        control_record.manifest_sha256 = Some(manifest_sha256.clone());
        control_record.size = manifest.size;
        control_record.updated_at_ms = committed_at_ms;
        let _ = plane
            .write_txn(&control_record, Some(&control_etag), cancel.clone())
            .await;
    }
    let payload = FileCommitPayload {
        format: FILE_COMMIT_PAYLOAD_FORMAT,
        file_key: req.file_key.to_owned(),
        file_ref: req.file_ref.as_str().to_owned(),
        generation: new_generation,
        parent_generation: manifest.parent_generation,
        manifest_key: manifest_key.clone(),
        manifest_sha256: manifest_sha256.clone(),
        size: manifest.size,
        chunk_size: manifest.chunk_size,
        committed_at_ms: req.now_ms,
    };
    let journal = match plane
        .append_journal_at(
            outcome.seq,
            JournalKind::FileCommit,
            &payload.to_json()?,
            cancel.clone(),
        )
        .await
    {
        Ok(_) => JournalSync::Appended,
        Err(error) if journal_failure_is_behind(&error) => JournalSync::Behind,
        Err(error) => return Err(error.into()),
    };

    Ok(PublishOutcome {
        file_key: outcome.file_key,
        generation: outcome.generation,
        revision: outcome.revision,
        manifest_key,
        manifest_sha256,
        head_etag: head_etag.as_str().to_owned(),
        seq: outcome.seq,
        replayed: outcome.replayed,
        journal,
    })
}
