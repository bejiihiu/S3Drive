//! What the catalog and the journal say, and the one transaction that makes the
//! destination the truth.

use std::time::Instant;

use s3drive_catalog::federation::journal::{self, IntentDetail, IntentOutcome, JournalError};
use s3drive_catalog::federation::objects::{
    self, CommittedLocation, CommittedPut, LocationSwap, ObjectError,
};
use s3drive_catalog::federation::{
    FederationError, JournalRow, JournalState, LocationRole, LocationRow, LocationState, ObjectRow,
};
use s3drive_core::{Etag, WriteCondition};
use s3drive_storage::{DeleteRequest, HeadRequest, StorageError};
use tokio_util::sync::CancellationToken;

use super::super::plan::MoveRequest;
use super::{Costs, Ends, Landed, MoveCtx, MoveError, MoveKind, MoveOutcome};
use crate::r#move::bytes::{condition_of, drop_source, now_ms, stored_checksum};

/// What the catalog said about the object before this run touched anything.
pub(super) struct Snapshot {
    pub(super) object: ObjectRow,
    pub(super) locations: Vec<LocationRow>,
}

impl Snapshot {
    fn on(&self, member: &str) -> Option<&LocationRow> {
        self.locations.iter().find(|row| row.member_id == member)
    }
}

/// The catalog's word on the copy that is the destination's.
pub(super) struct LandedRow {
    member: String,
    physical_key: String,
    etag: Option<String>,
    size: Option<u64>,
}

impl LandedRow {
    fn of(row: &LocationRow) -> Self {
        Self {
            member: row.member_id.clone(),
            physical_key: row.physical_key.clone(),
            etag: row.member_etag.clone(),
            size: row.member_size,
        }
    }

    /// What this copy holds, falling back on the object's own size.
    fn size_or(&self, object_size: u64) -> u64 {
        self.size.unwrap_or(object_size)
    }
}

/// Where this request already is, read from the catalog and the journal — the same
/// two things recovery reads, so a resumed move and a recovered one cannot diverge.
pub(super) enum Next {
    /// Nothing of ours is at the destination yet: carry the bytes over.
    Copy {
        /// an open row for this exact request, to reuse instead of writing a
        /// second one.
        open: Option<JournalRow>,
    },
    /// The swap is recorded and only the source delete is outstanding.
    Finish {
        /// the row to close.
        seq: u64,
        /// the copy the catalog points at.
        landed: LandedRow,
    },
    /// A replica write already landed; only the journal needs closing.
    Settle {
        /// the row to close.
        seq: u64,
    },
    /// The request is already complete.
    Complete,
}

pub(super) async fn load_snapshot(
    ctx: &MoveCtx,
    request: &MoveRequest,
) -> Result<Snapshot, MoveError> {
    let key = request.key.clone();
    let snapshot = ctx
        .catalog_call(move |catalog| {
            catalog.read(|conn| {
                let Some(object) = objects::object_get(conn, &key)? else {
                    return Ok(None);
                };
                let locations = objects::locations_of(conn, &key)?;
                Ok(Some(Snapshot { object, locations }))
            })
        })
        .await?;
    let snapshot = snapshot.ok_or_else(|| MoveError::SourceMissing {
        key: request.key.clone(),
        reason: "the catalog holds no row for it".to_owned(),
    })?;
    if snapshot.object.is_deleted() {
        return Err(MoveError::SourceMissing {
            key: request.key.clone(),
            reason: "the row is a tombstone".to_owned(),
        });
    }
    if snapshot.object.version != request.expected_version {
        return Err(MoveError::VersionMoved {
            key: request.key.clone(),
            expected: request.expected_version,
            found: snapshot.object.version,
        });
    }
    if snapshot.object.size != request.bytes {
        return Err(MoveError::SourceChanged {
            key: request.key.clone(),
            reason: format!(
                "the catalog says {} bytes, the plan says {}",
                snapshot.object.size, request.bytes
            ),
        });
    }
    Ok(snapshot)
}

/// The open journal row for exactly this request, if there is one.
pub(super) async fn open_intent(
    ctx: &MoveCtx,
    request: &MoveRequest,
    kind: MoveKind,
) -> Result<Option<JournalRow>, MoveError> {
    let key = request.key.clone();
    let rows = ctx
        .catalog_call(move |catalog| {
            catalog
                .read(|conn| journal::open_intents_for_key(conn, &key).map_err(journal_to_catalog))
        })
        .await?;
    let wanted = kind.journal_op();
    Ok(rows.into_iter().rev().find(|row| {
        row.op == wanted
            && row.src_member.as_deref() == Some(request.from.as_str())
            && row.dst_member.as_deref() == Some(request.to.as_str())
            && row.src_physical.as_deref() == Some(request.src_physical.as_str())
            && row.dst_physical.as_deref() == Some(request.key.as_str())
    }))
}

/// A journal refusal as the catalog's own error: sqlite trouble is shared, and
/// anything else is a row this build cannot read.
fn journal_to_catalog(error: JournalError) -> FederationError {
    match error {
        JournalError::Catalog(inner) => inner,
        other => FederationError::CorruptRow {
            table: "journal",
            id: "move".to_owned(),
            reason: other.to_string(),
        },
    }
}

/// Read the catalog and the journal and decide what is left to do. Never guesses:
/// every branch is a state one of them states.
pub(super) fn plan_next(
    request: &MoveRequest,
    kind: MoveKind,
    snapshot: &Snapshot,
    open: Option<JournalRow>,
) -> Result<Next, MoveError> {
    let landed = snapshot.on(request.to.as_str());
    let sourced = snapshot.on(request.from.as_str());
    let open = open.filter(|row| !row.state.is_terminal());

    match (sourced, landed) {
        (Some(_), Some(_)) => match kind {
            // the object already has a copy there and still has its source: a move
            // onto an occupied member is somebody else's decision
            MoveKind::Move => Err(MoveError::DestinationExists {
                key: request.key.clone(),
                member: request.to.as_str().to_owned(),
            }),
            MoveKind::Replicate => Ok(Next::Complete),
        },
        (None, Some(landed)) => {
            let landed = LandedRow::of(landed);
            match (kind, open) {
                (MoveKind::Move, Some(row)) if row.state == JournalState::Applied => {
                    Ok(Next::Finish {
                        seq: row.seq,
                        landed,
                    })
                }
                (MoveKind::Replicate, Some(row)) if row.state == JournalState::Applied => {
                    Ok(Next::Settle { seq: row.seq })
                }
                (_, Some(row)) => Err(MoveError::IntentOutOfStep {
                    seq: row.seq,
                    state: row.state.as_str(),
                }),
                (_, None) => Ok(Next::Complete),
            }
        }
        // nothing of ours is at the destination yet: a resumed request reuses its
        // row, a new one gets its own
        (Some(_), None) => Ok(Next::Copy { open }),
        (None, None) => Err(MoveError::SourceCopyMissing {
            member: request.from.as_str().to_owned(),
        }),
    }
}

/// Write the multipart upload id into the intent's `detail`.
///
/// This is the one thing a streamed move has to say *after* `begin_intent`: the id
/// is the destination's answer, and the intent was written before the destination
/// was asked. From here on a rollback can abort the parts this attempt created and a
/// resume adopts this upload instead of starting a second one.
pub(super) async fn note_upload(ctx: &MoveCtx, seq: u64, upload_id: &str) -> Result<(), MoveError> {
    let detail = IntentDetail {
        upload_id: Some(upload_id.to_owned()),
        ..IntentDetail::default()
    };
    let now = now_ms();
    ctx.catalog_call(move |catalog| {
        catalog.write(move |tx| journal::set_intent_detail(tx, seq, &detail, now))
    })
    .await
}

pub(super) async fn begin_intent(
    ctx: &MoveCtx,
    request: &MoveRequest,
    kind: MoveKind,
) -> Result<u64, MoveError> {
    let intent = journal::NewIntent::new(kind.journal_op(), request.key.clone())
        .source(request.from.as_str())
        .source_physical(request.src_physical.as_str())
        .destination(request.to.as_str())
        .destination_physical(request.key.as_str())
        .expecting(request.expected_version)
        .sized(request.bytes);
    let now = now_ms();
    ctx.catalog_call(move |catalog| catalog.write(|tx| journal::begin_intent(tx, intent, now)))
        .await
}

/// `applied -> committed`, once the source copy is gone.
pub(super) async fn close_intent(ctx: &MoveCtx, seq: u64) -> Result<(), MoveError> {
    let now = now_ms();
    ctx.catalog_call(move |catalog| {
        catalog.write(|tx| journal::finish_intent(tx, seq, IntentOutcome::Committed, now))
    })
    .await
}

/// `pending -> abandoned`, for an attempt that left nothing of ours at the
/// destination. A refusal to close it is loud: the row then stays open for
/// recovery, which is the honest outcome, not a silent one.
pub(super) async fn abandon_intent(ctx: &MoveCtx, seq: u64) {
    let now = now_ms();
    let answer = ctx
        .catalog_call(move |catalog| {
            catalog.write(|tx| journal::finish_intent(tx, seq, IntentOutcome::Abandoned, now))
        })
        .await;
    if let Err(error) = answer {
        tracing::warn!(seq, %error, "an abandoned move intent could not be closed");
    }
}

/// One catalog transaction: the revision is still the planned one, the copy moves,
/// the journal records that the destination is now the truth.
pub(super) async fn commit(
    ctx: &MoveCtx,
    request: &MoveRequest,
    kind: MoveKind,
    ends: &Ends,
    landed: &Landed,
    seq: u64,
) -> Result<(), MoveError> {
    let now = now_ms();
    let key = request.key.clone();
    let from = request.from.as_str().to_owned();
    let to = request.to.as_str().to_owned();
    let physical = request.key.clone();
    let member_etag = landed.info.etag.clone();
    let size = request.bytes;
    let expected_version = request.expected_version;
    let digest = landed.digest.clone();
    let condition = WriteCondition::MatchEtag(
        Etag::new(format!("\"p{expected_version}\"")).map_err(|error| MoveError::InvalidKey {
            reason: format!("the pool revision is not an etag: {error}"),
        })?,
    );

    let answer: Result<(), MoveError> = ctx
        .catalog_call(move |catalog| {
            // IMMEDIATE, not the deferred default: this transaction checks the
            // object's revision and then writes, and a deferred transaction would
            // read a snapshot another writer can already have moved past
            catalog.write_immediate(|tx| -> Result<(), MoveError> {
                match kind {
                    MoveKind::Move => objects::swap_location(
                        tx,
                        LocationSwap {
                            key: key.clone(),
                            from,
                            to,
                            physical_key: physical,
                            key_digest: None,
                            endpoint_fingerprint: None,
                            member_etag,
                            member_size: Some(size),
                            expected_version,
                            now_ms: now,
                        },
                    )?,
                    MoveKind::Replicate => {
                        let existing = objects::object_get(tx, &key)?
                            .ok_or_else(|| ObjectError::ObjectNotFound { key: key.clone() })?;
                        let mut put = CommittedPut::new(key.clone(), size, existing.origin, now);
                        put.checksum = Some(stored_checksum(&digest));
                        put.copies_expected = existing.copies_expected;
                        put.condition = condition;
                        let mut location =
                            CommittedLocation::new(to, physical, LocationRole::Replica);
                        location.member_etag = member_etag;
                        location.member_size = Some(size);
                        location.state = LocationState::Present;
                        put.locations.push(location);
                        objects::commit_put(tx, put)?;
                    }
                }
                journal::finish_intent(tx, seq, IntentOutcome::Applied, now)?;
                if kind == MoveKind::Replicate {
                    // a replica has no source delete to wait for, so its row is
                    // finished in the same transaction
                    journal::finish_intent(tx, seq, IntentOutcome::Committed, now)?;
                }
                Ok(())
            })
        })
        .await;

    match answer {
        Ok(()) => Ok(()),
        Err(error) => {
            // another writer winning the revision, or a copy the catalog would not
            // rebase onto: our copy is not the object's truth, so it goes
            if is_conflict(&error) {
                discard(ctx, request, ends, landed, seq).await;
            }
            Err(conflict_flavoured(error, request))
        }
    }
}

/// Did the catalog refuse because the world moved under the move?
fn is_conflict(error: &MoveError) -> bool {
    matches!(error, MoveError::Objects(inner) if inner.is_conflict())
}

/// Turn the catalog's refusal into the typed one this module reports.
fn conflict_flavoured(error: MoveError, request: &MoveRequest) -> MoveError {
    match error {
        MoveError::Objects(ObjectError::VersionConflict {
            expected, found, ..
        }) => MoveError::VersionMoved {
            key: request.key.clone(),
            expected,
            found,
        },
        MoveError::Objects(ObjectError::ObjectNotFound { .. }) => MoveError::SourceMissing {
            key: request.key.clone(),
            reason: "the object row vanished inside the move's own transaction".to_owned(),
        },
        other => other,
    }
}

/// Take back a destination copy this run wrote but will not commit.
///
/// The delete is guarded by the etag the member handed back, so it can only remove
/// our own copy. When it cannot even do that, the intent is left open instead of
/// abandoned: "abandoned" would say the destination is clean, and we would be
/// guessing.
pub(super) async fn discard(
    ctx: &MoveCtx,
    request: &MoveRequest,
    ends: &Ends,
    landed: &Landed,
    seq: u64,
) {
    let started = Instant::now();
    let removed = ends
        .destination
        .delete(
            DeleteRequest {
                key: ends.key.clone(),
                condition: condition_of(landed.info.etag.clone()),
            },
            CancellationToken::new(),
        )
        .await;
    ctx.observe(&ends.destination_id, started, &removed).await;
    match removed {
        Ok(()) | Err(StorageError::NotFound { .. }) => abandon_intent(ctx, seq).await,
        Err(error) => tracing::warn!(
            seq,
            member = %request.to,
            %error,
            "a refused move left bytes at the destination that could not be deleted; the \
             intent stays open for recovery, and a sweep will report the copy"
        ),
    }
}

/// Finish a move whose commit is in the journal but whose source delete is not.
pub(super) async fn finish_after_commit(
    ctx: &MoveCtx,
    request: &MoveRequest,
    seq: u64,
    landed: &LandedRow,
    ends: &Ends,
    costs: Costs,
    cancel: &CancellationToken,
) -> Result<MoveOutcome, MoveError> {
    let (removed, leftover) = drop_source(ctx, ends, request, cancel).await;
    if removed {
        close_intent(ctx, seq).await?;
    }
    Ok(MoveOutcome {
        key: request.key.clone(),
        kind: MoveKind::Move,
        seq,
        bytes: request.bytes,
        bytes_read: costs.bytes_read,
        bytes_written: costs.bytes_written,
        requests: costs.requests + 1,
        verified: super::Verification::Recorded,
        destination: super::LandedCopy {
            member: landed.member.clone(),
            physical_key: landed.physical_key.clone(),
            etag: landed.etag.clone(),
            size: landed.size_or(request.bytes),
        },
        source_removed: removed,
        leftover,
        resumed: true,
    })
}

/// The answer for a request that needs no bytes moved: the catalog already holds
/// the copy, so all this run does is look at the source to say honestly whether
/// anything is left there.
pub(super) async fn complete_outcome(
    ctx: &MoveCtx,
    request: &MoveRequest,
    kind: MoveKind,
    snapshot: &Snapshot,
    ends: &Ends,
    costs: &mut Costs,
    cancel: &CancellationToken,
) -> MoveOutcome {
    let landed = snapshot
        .on(request.to.as_str())
        .map(LandedRow::of)
        .unwrap_or(LandedRow {
            member: request.to.as_str().to_owned(),
            physical_key: request.key.clone(),
            etag: None,
            size: Some(request.bytes),
        });
    let size = landed.size_or(request.bytes);
    let mut source_removed = kind == MoveKind::Replicate;
    let mut leftover = None;
    if kind == MoveKind::Move {
        let started = Instant::now();
        let answer = ends
            .source
            .head(HeadRequest::new(ends.source_key.clone()), cancel.clone())
            .await;
        ctx.observe(&ends.source_id, started, &answer).await;
        match answer {
            Ok(found) => {
                costs.requests += 1;
                // the matrix' fifth row: the move is committed and the source delete is
                // outstanding. One guarded attempt finishes it now; a source whose
                // etag the plan did not record is left alone and reported, because an
                // unconditional delete of whatever sits at that key is not this
                // function's to make.
                if ends.source_condition.is_unconditional() {
                    leftover = Some(format!(
                        "member {} still holds {} bytes at {:?} and the plan recorded no \
                         etag to guard the delete",
                        request.from, found.size, request.src_physical
                    ));
                } else {
                    let (removed, why) =
                        super::bytes::drop_source(ctx, ends, request, cancel).await;
                    costs.requests += 1;
                    source_removed = removed;
                    leftover = why;
                }
            }
            Err(StorageError::NotFound { .. }) => {
                costs.requests += 1;
                source_removed = true;
            }
            Err(error) => {
                costs.requests += 1;
                leftover = Some(format!("the source member did not answer: {error}"));
            }
        }
    }
    MoveOutcome {
        key: request.key.clone(),
        kind,
        seq: 0,
        bytes: request.bytes,
        bytes_read: costs.bytes_read,
        bytes_written: costs.bytes_written,
        requests: costs.requests,
        verified: super::Verification::Recorded,
        destination: super::LandedCopy {
            member: landed.member,
            physical_key: landed.physical_key,
            etag: landed.etag,
            size,
        },
        source_removed,
        leftover,
        resumed: true,
    }
}
