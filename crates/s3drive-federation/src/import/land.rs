//! The pass itself: scan, decide, move the bytes a copy needs, commit one batch at a
//! time.
//!
//! ## The three shapes of a pass
//!
//! | member mode | what a pass does |
//! |---|---|
//! | `managed` | the member's prefix belongs to the pool. Keys under the reserved prefix are counted and skipped; **the first foreign key refuses the pass** with its count and its first examples, unless the caller asked to adopt — which turns the pass into an `import` |
//! | `attach` | every key becomes a catalog row at `foreign/<member>/<original>` with `origin = attached`. Nothing moves and nothing is renamed; an edit is written back to the same member, because a live object is never re-placed |
//! | `import` | adopted in place (the member's key *is* the pool's key, no byte moves) or, with `copy`, copied into `foreign/<member>/<original>` inside the same member and the source removed |
//!
//! ## Transaction boundaries
//!
//! Three phases per batch of scanned keys, and the boundary between them is the rule
//! "no transaction is ever held across a member call":
//!
//! 1. **decide** — one catalog *read* of the whole batch (the `decide` module): for each
//!    key, does the pool know it, is this member's copy the same one, and if not, where
//!    the policy puts it. Nothing is written.
//! 2. **move** — the only member calls of the pass: a copy needs the bytes, and a
//!    conflict-area deposit needs them too. One object in memory at a time; a member that
//!    answers "no" is one refused key, not a dead pass.
//! 3. **commit** — one catalog *transaction* for the whole batch, every row written under
//!    `CreateNew`. A key that appeared between (1) and (3) fails its condition and is
//!    recorded as a conflict instead of being overwritten; a broken catalog aborts the
//!    batch and the report is not returned at all.
//!
//! A re-run is therefore idempotent by construction: every key from the first run
//! classifies as "already here", the batch is empty, and no transaction is opened at all —
//! which is what `changed() == 0` means.
//!
//! ## What a dry run may not do
//!
//! `dry_run` stops after phase 1. It writes no row, opens no transaction, and asks a
//! member for nothing beyond the listing it was already reading — which is what makes
//! `--dry-run` safe against a bucket somebody else is still using.
//!
//! ## What a copy does after the commit
//!
//! `--copy` means "the bytes move, once", so once the pool's row is committed the
//! member's original key is deleted, guarded by the etag the listing gave. A source that
//! changed under us, or a member that refuses the delete, is *kept* and reported: the pool
//! never deletes an object it cannot describe.

use std::sync::Arc;

use s3drive_catalog::federation::objects::{self, CommittedLocation, CommittedPut};
use s3drive_catalog::federation::{Checksum as StoredChecksum, LocationRole};
use s3drive_core::{
    ByteRange, Checksum, ChecksumAlgorithm, Etag, ObjectKey, ReadCondition, WriteCondition,
};
use s3drive_pool::{MemberLifecycle, MemberMode, MemberSpec};
use s3drive_storage::{
    GetRangeRequest, HeadRequest, PutRequest, StorageError, ensure_not_cancelled,
};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use crate::import::conflicts;
use crate::import::decide::{Action, Context, classify};
use crate::import::scan::{MAX_PAGES_IN_FLIGHT, ScannedKey, Walk};
use crate::import::types::{
    ConflictDeposit, ConflictRecord, ImportError, ImportOptions, ImportReport, ImportSink,
    ImportedEntry, REPORTED_EXAMPLES, reportable,
};
use crate::{FederatedStore, MemberStore, StoreError};

/// Import one member's existing objects into the pool catalog.
///
/// # Errors
///
/// [`ImportError::UnknownMember`] / [`ImportError::Detached`] when the pool does not
/// describe the member as one that can be imported from; [`ImportError::ForeignPrefix`]
/// when a managed member holds keys that are not the pool's and the caller did not ask to
/// adopt them; [`ImportError::ListingRepeats`] and friends when the member lies about its
/// own listing; [`ImportError::Storage`] when a member stops answering; and
/// [`ImportError::Store`] when the catalog refuses. A key the pass will not import is
/// *reported*, never raised.
pub async fn import_member(
    store: &FederatedStore,
    options: &ImportOptions,
    sink: &dyn ImportSink,
    cancel: CancellationToken,
) -> Result<ImportReport, ImportError> {
    ensure_not_cancelled(&cancel)?;
    let spec = store
        .pool()
        .member(&options.member)
        .ok_or_else(|| ImportError::UnknownMember {
            member: options.member.as_str().to_owned(),
        })?
        .clone();
    let member = Arc::clone(store.member_or_err(&options.member)?);
    if member.lifecycle() == MemberLifecycle::Detached {
        return Err(ImportError::Detached {
            member: options.member.as_str().to_owned(),
        });
    }

    let (mode, copy) = plan_mode(&spec, options)?;
    let context = Context {
        member: options.member.clone(),
        mode,
        policy: options.policy,
        copy,
        now_ms: options.now_ms,
    };
    let mut report = ImportReport::new(options.member.clone(), mode, options.dry_run, false);

    let mut walk = Walk::new(
        Arc::clone(&member),
        store.pool().reserved_prefix.clone(),
        options.page_size,
        options.max_pages,
    )
    .gate(Arc::new(Semaphore::new(MAX_PAGES_IN_FLIGHT)));
    if copy {
        // the pool's own copies live under `foreign/<member>/` inside the member, and a
        // pass must not import them a second time
        walk = walk.skipping(conflicts::member_namespace(&options.member));
    }

    let mut batch: Vec<ScannedKey> = Vec::new();
    // a managed member's foreign keys are refused, and the refusal names the first few
    let mut foreign_in_managed = 0_u64;
    let mut foreign_examples: Vec<String> = Vec::new();

    let pass = Pass {
        store,
        options,
        context: &context,
        member: &member,
        sink,
        cancel: &cancel,
    };

    while let Some(page) = walk.next_page(&cancel).await? {
        report.pages = walk.pages();
        report.scanned += (page.keys.len() as u64) + page.own + (page.skipped.len() as u64);
        report.own += page.own;
        for skipped in &page.skipped {
            report.refuse(&skipped.key, skipped.reason);
        }

        if mode == MemberMode::Managed {
            foreign_in_managed += page.keys.len() as u64;
            for key in &page.keys {
                if foreign_examples.len() < REPORTED_EXAMPLES {
                    foreign_examples.push(reportable(&key.key));
                }
            }
            if foreign_in_managed > 0 {
                return Err(ImportError::ForeignPrefix {
                    member: options.member.as_str().to_owned(),
                    count: foreign_in_managed,
                    examples: foreign_examples,
                });
            }
            continue;
        }

        for key in page.keys {
            batch.push(key);
            if batch.len() >= options.batch {
                pass.flush(&batch, &mut report).await?;
                batch.clear();
            }
        }
    }
    pass.flush(&batch, &mut report).await?;

    report.truncated = walk.truncated();
    Ok(report)
}

/// The mode a pass really uses, and whether it copies bytes.
///
/// `managed` + "yes, this prefix is not empty and I meant it" *is* an import — a managed
/// member is declared as owned, so filling it from what is already there is the same
/// operation by a different door — and the alternative (a fourth mode) would be a mode with no
/// document behind it.
fn plan_mode(
    spec: &MemberSpec,
    options: &ImportOptions,
) -> Result<(MemberMode, bool), ImportError> {
    match spec.mode {
        MemberMode::Managed if !options.adopt_foreign => Ok((MemberMode::Managed, false)),
        // attach mirrors a member's own tree where it lies; copying it elsewhere is a
        // different command, so `--copy` is not honoured here
        MemberMode::Attach => Ok((MemberMode::Attach, false)),
        MemberMode::Managed | MemberMode::Import => {
            let copy = !options.adopt;
            if copy && !spec.conditional_writes.is_confirmed() {
                return Err(ImportError::CopyNeedsConditions {
                    member: spec.id.as_str().to_owned(),
                });
            }
            Ok((MemberMode::Import, copy))
        }
    }
}

/// A key the pass decided to create, before its bytes were touched.
#[derive(Debug)]
struct Pending {
    scanned: ScannedKey,
    catalog_key: String,
    deposit: bool,
    /// The member whose row already owns the path, when this create resolves a conflict.
    held_by: Option<String>,
}

/// One key whose bytes are in place, ready for the commit.
#[derive(Debug)]
struct Landed {
    scanned: ScannedKey,
    catalog_key: String,
    physical_key: String,
    etag: Option<String>,
    checksum: Option<StoredChecksum>,
    deposited: bool,
}

/// Everything one batch needs to be worked, in one value.
///
/// Passed as a struct rather than six arguments because every phase of a batch needs all
/// of them and a positional list of that length invites a swap.
struct Pass<'a> {
    store: &'a FederatedStore,
    options: &'a ImportOptions,
    context: &'a Context,
    member: &'a Arc<MemberStore>,
    sink: &'a dyn ImportSink,
    cancel: &'a CancellationToken,
}

impl Pass<'_> {
    /// Decide, move, commit one batch.
    async fn flush(
        &self,
        batch: &[ScannedKey],
        report: &mut ImportReport,
    ) -> Result<(), ImportError> {
        if batch.is_empty() {
            return Ok(());
        }

        let keys = batch.to_vec();
        let deciding = self.context.clone();
        let decisions = self
            .store
            .catalog()
            .read(move |catalog| {
                catalog.read(|conn| {
                    let mut out = Vec::with_capacity(keys.len());
                    for key in &keys {
                        out.push(classify(conn, &deciding, key)?);
                    }
                    Ok(out)
                })
            })
            .await?;

        let mut pending: Vec<Pending> = Vec::new();
        for decision in decisions {
            let held_by = decision
                .conflict
                .as_ref()
                .and_then(|conflict| conflict.held_by.clone());
            if let Some(conflict) = decision.conflict {
                report.conflict(conflict);
            }
            match decision.action {
                Action::Skip { leftover } => {
                    report.skipped += 1;
                    if leftover {
                        report.leftovers += 1;
                    }
                }
                Action::Refused { reason } => report.refuse(&decision.scanned.key, reason),
                Action::Create {
                    catalog_key,
                    deposit,
                } => {
                    if self.options.dry_run {
                        report.created += 1;
                        continue;
                    }
                    pending.push(Pending {
                        scanned: decision.scanned,
                        catalog_key,
                        deposit,
                        held_by,
                    });
                }
            }
        }
        if self.options.dry_run || pending.is_empty() {
            return Ok(());
        }

        let mut landed: Vec<Landed> = Vec::with_capacity(pending.len());
        for item in pending {
            if let Some(done) = move_bytes(
                self.member,
                self.context,
                &item,
                self.sink,
                report,
                self.cancel,
            )
            .await?
            {
                landed.push(done);
            }
        }
        if landed.is_empty() {
            return Ok(());
        }
        let created = commit(self.store, self.context, &landed, report, self.sink).await?;
        if self.context.copy {
            for (land, made) in landed.iter().zip(created) {
                if made {
                    delete_source(self.member, land, report, self.cancel).await?;
                }
            }
        }
        Ok(())
    }
}

/// Do the member work one key needs: a copy, a deposit, or nothing at all.
///
/// Returns `None` when the key was refused — the reason is already in the report — and an
/// error only when the pass cannot go on at all (cancellation, a member that stopped
/// answering).
async fn move_bytes(
    member: &Arc<MemberStore>,
    context: &Context,
    pending: &Pending,
    sink: &dyn ImportSink,
    report: &mut ImportReport,
    cancel: &CancellationToken,
) -> Result<Option<Landed>, ImportError> {
    ensure_not_cancelled(cancel)?;
    let scanned = &pending.scanned;
    let physical = context.physical_key(&scanned.key);
    if !(context.copy || pending.deposit) {
        // adopted in place: the listing *is* the member's word about its own bytes
        return Ok(Some(Landed {
            scanned: scanned.clone(),
            catalog_key: pending.catalog_key.clone(),
            physical_key: physical,
            etag: scanned.etag.clone(),
            checksum: None,
            deposited: false,
        }));
    }

    let byte_source = ObjectKey::new(scanned.key.clone()).map_err(|error| {
        ImportError::Storage(StorageError::InvalidRequest(format!(
            "the listing named a key this build cannot read: {error}"
        )))
    })?;
    let outcome = match member
        .object_store()
        .get_range(
            GetRangeRequest::new(byte_source, ByteRange::open_ended(0)),
            cancel.clone(),
        )
        .await
    {
        Ok(outcome) => outcome,
        Err(error) => return member_refusal(scanned, error, report),
    };
    let read = outcome.data.len() as u64;
    if read != scanned.size {
        // the listing is not the truth about the bytes: refuse the key, keep the pass
        report.refuse(
            &scanned.key,
            format!(
                "the listing said {} bytes but the member served {read}",
                scanned.size
            ),
        );
        return Ok(None);
    }
    report.copied_bytes += read;
    let checksum = sha256(&outcome.data)?;

    let mut deposited = false;
    if pending.deposit {
        let deposit = ConflictDeposit {
            key: &scanned.key,
            member: &context.member,
            held_by: pending.held_by.as_deref(),
            etag: scanned.etag.as_deref(),
            bytes: &outcome.data,
        };
        match sink.conflicted(&deposit) {
            Ok(()) => deposited = true,
            Err(message) => report.sink_failures.push(format!(
                "the conflict area refused {}: {message}",
                reportable(&scanned.key)
            )),
        }
    }

    if !context.copy {
        return Ok(Some(Landed {
            scanned: scanned.clone(),
            catalog_key: pending.catalog_key.clone(),
            physical_key: physical,
            etag: scanned.etag.clone(),
            checksum: Some(checksum),
            deposited,
        }));
    }

    let destination = ObjectKey::new(physical.clone()).map_err(|error| {
        ImportError::Storage(StorageError::InvalidRequest(format!(
            "the pool key for {} is not usable: {error}",
            reportable(&scanned.key)
        )))
    })?;
    let request = PutRequest {
        key: destination,
        data: outcome.data,
        condition: WriteCondition::CreateNew,
        // the digest goes into the catalog, not to the member: not every member has an
        // algorithm it can check, and a checksum nobody verifies is decoration
        checksum: None,
        content_type: None,
    };
    match member.object_store().put(request, cancel.clone()).await {
        Ok(outcome) => Ok(Some(Landed {
            scanned: scanned.clone(),
            catalog_key: pending.catalog_key.clone(),
            physical_key: physical,
            etag: outcome.revision.etag.map(|etag| etag.as_str().to_owned()),
            checksum: Some(checksum),
            deposited,
        })),
        // a copy an earlier run left behind: adopt it when its bytes are the ones we just
        // read, refuse it when they are not
        Err(StorageError::PreconditionFailed | StorageError::ConditionalConflict) => {
            adopt_leftover(member, pending, &physical, checksum, deposited, cancel).await
        }
        Err(error) => member_refusal(scanned, error, report),
    }
}

/// The copy key already holds something. Is it our own interrupted copy?
///
/// Only the bytes answer that: a name and a size are the member's word, and this is
/// exactly the case where the member's word is not enough.
async fn adopt_leftover(
    member: &Arc<MemberStore>,
    pending: &Pending,
    physical: &str,
    expected: StoredChecksum,
    deposited: bool,
    cancel: &CancellationToken,
) -> Result<Option<Landed>, ImportError> {
    let key = match ObjectKey::new(physical.to_owned()) {
        Ok(key) => key,
        Err(_) => return Ok(None),
    };
    let Ok(metadata) = member
        .object_store()
        .head(HeadRequest::new(key.clone()), cancel.clone())
        .await
    else {
        return Ok(None);
    };
    let Ok(bytes) = member
        .object_store()
        .get_range(
            GetRangeRequest::new(key, ByteRange::open_ended(0)),
            cancel.clone(),
        )
        .await
    else {
        return Ok(None);
    };
    // wire against wire: both sides are the algorithm's base64 spelling, so "the same
    // digest" is a comparison, not a guess
    if sha256(&bytes.data)? != expected {
        return Ok(None);
    }
    Ok(Some(Landed {
        scanned: pending.scanned.clone(),
        catalog_key: pending.catalog_key.clone(),
        physical_key: physical.to_owned(),
        etag: metadata.revision.etag.map(|etag| etag.as_str().to_owned()),
        checksum: Some(expected),
        deposited,
    }))
}

/// A member's answer that is not "here are the bytes": cancellation and an unreachable
/// member stop the pass, anything else is one refused key.
fn member_refusal(
    scanned: &ScannedKey,
    error: StorageError,
    report: &mut ImportReport,
) -> Result<Option<Landed>, ImportError> {
    match error {
        StorageError::Cancelled | StorageError::Unavailable { .. } => {
            Err(ImportError::Storage(error))
        }
        _ => {
            report.refuse(&scanned.key, error.to_string());
            Ok(None)
        }
    }
}

/// Remove the member's own key once the pool's copy is committed.
///
/// The delete is guarded by the etag the listing gave, so an object that changed under us
/// is *not* deleted — it is kept and reported, and the next pass sees it as a conflict.
async fn delete_source(
    member: &Arc<MemberStore>,
    land: &Landed,
    report: &mut ImportReport,
    cancel: &CancellationToken,
) -> Result<(), ImportError> {
    ensure_not_cancelled(cancel)?;
    let key = ObjectKey::new(land.scanned.key.clone()).map_err(|error| {
        ImportError::Storage(StorageError::InvalidRequest(format!(
            "the listing named a key this build cannot read: {error}"
        )))
    })?;
    let etag = match land.scanned.etag.as_deref().map(Etag::new) {
        Some(Ok(etag)) => Some(etag),
        // an etag the seam cannot carry means no guard: leaving the source and saying so
        // beats deleting an object nobody can describe
        Some(Err(error)) => {
            report.leftovers += 1;
            report.warnings.push(format!(
                "the source {} was kept: its etag is not usable ({error})",
                reportable(&land.scanned.key)
            ));
            return Ok(());
        }
        None => None,
    };
    let request = s3drive_storage::DeleteRequest {
        key,
        condition: ReadCondition::new(etag, None),
    };
    match member.object_store().delete(request, cancel.clone()).await {
        Ok(()) => Ok(()),
        Err(StorageError::Cancelled) => Err(ImportError::Storage(StorageError::Cancelled)),
        Err(error) => {
            report.leftovers += 1;
            report.warnings.push(format!(
                "the source {} was kept: {error}",
                reportable(&land.scanned.key)
            ));
            Ok(())
        }
    }
}

/// Write the batch's rows in one transaction, then tell the sink what became visible.
///
/// The answer says, per [`Landed`] row in the same order, whether it was written (as
/// opposed to refused by its condition because the path was taken meanwhile).
async fn commit(
    store: &FederatedStore,
    context: &Context,
    landed: &[Landed],
    report: &mut ImportReport,
    sink: &dyn ImportSink,
) -> Result<Vec<bool>, ImportError> {
    let origin = context.origin();
    let member = context.member.as_str().to_owned();
    let rows: Vec<RowPlan> = landed
        .iter()
        .map(|land| RowPlan {
            key: land.catalog_key.clone(),
            size: land.scanned.size,
            checksum: land.checksum.clone(),
            physical: land.physical_key.clone(),
            etag: land.etag.clone(),
            // an imported row's time is the member's own `LastModified`; `commit_put`
            // stamps creation and modification with one instant, and "when the bytes were
            // made" is the honest one for both
            modified: land.scanned.modified_ms.unwrap_or(context.now_ms),
        })
        .collect();

    let outcomes = store
        .catalog()
        .write(move |tx| {
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                let mut put = CommittedPut::new(row.key.clone(), row.size, origin, row.modified);
                put.checksum = row.checksum;
                put.copies_expected = 1;
                put.condition = WriteCondition::CreateNew;
                let mut location =
                    CommittedLocation::new(member.clone(), row.physical, LocationRole::Primary);
                location.member_etag = row.etag;
                location.member_size = Some(row.size);
                put.locations.push(location);
                match objects::commit_put(tx, put) {
                    Ok(outcome) => out.push(Ok(outcome.version)),
                    // the path was taken between the scan and the commit: a conflict, never
                    // an overwrite. Any other refusal is the catalog breaking, which aborts
                    // the batch instead of losing the rest silently.
                    Err(error) if error.is_conflict() => out.push(Err(error.to_string())),
                    Err(error) => return Err(StoreError::from(error)),
                }
            }
            Ok(out)
        })
        .await?;

    let mut created = Vec::with_capacity(outcomes.len());
    for (land, failure) in landed.iter().zip(outcomes) {
        match failure {
            Ok(version) => {
                created.push(true);
                report.created += 1;
                let entry = ImportedEntry {
                    key: &land.catalog_key,
                    member: &context.member,
                    physical_key: &land.physical_key,
                    size: land.scanned.size,
                    version,
                    modified_at_ms: land.scanned.modified_ms.unwrap_or(context.now_ms),
                    via: context.via(),
                };
                if let Err(message) = sink.imported(&entry) {
                    report.sink_failures.push(format!(
                        "the namespace refused {}: {message}",
                        reportable(&land.catalog_key)
                    ));
                }
            }
            Err(reason) => {
                created.push(false);
                report.conflict(ConflictRecord {
                    key: reportable(&land.catalog_key),
                    member: context.member.clone(),
                    held_by: None,
                    resolved: None,
                    policy: context.policy,
                    deposited: land.deposited,
                    detail: format!("the path was taken before the commit: {reason}"),
                });
            }
        }
    }
    Ok(created)
}

/// One row the commit will write, copied out of the [`Landed`] so the transaction can own
/// it.
struct RowPlan {
    key: String,
    size: u64,
    checksum: Option<StoredChecksum>,
    physical: String,
    etag: Option<String>,
    modified: u64,
}

/// The whole-object digest, stored the way the catalog spells a checksum: the
/// algorithm's wire form (base64), which is the one spelling every reader compares
/// against. Hex here would make every later move of an imported object refuse.
fn sha256(data: &[u8]) -> Result<StoredChecksum, ImportError> {
    use sha2::Digest as _;

    let digest = Checksum::from_digest(ChecksumAlgorithm::Sha256, &sha2::Sha256::digest(data))
        .map_err(|error| {
            ImportError::Storage(StorageError::InvalidRequest(format!(
                "a computed checksum is not a checksum: {error}"
            )))
        })?;
    Ok(StoredChecksum::from_core(&digest))
}
