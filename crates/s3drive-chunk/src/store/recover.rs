//! Recovery and close: the store's halves of the T21 crash-recovery matrix and
//! the signed catalog snapshot cadence (design §3.1, §4.6, §5.4).

use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};

use s3drive_pool::MemberLifecycle;
use s3drive_transaction::{RecoveryOptions, RecoveryReport, catalog_snapshot_body};
use tokio_util::sync::CancellationToken;

use crate::errors::ChunkError;
use crate::piece_write::member_endpoint_fingerprint;

use super::ChunkStore;
use super::offload;

impl ChunkStore {
    /// Run one crash-recovery pass (T21): piece intents, then chunk
    /// transactions, then the control reconcile and journal debt.
    ///
    /// The caller must hold the pool's exclusive lock. Member adapters and
    /// endpoint fingerprints are taken from the live fleet; a detached member
    /// is left out so its intents stay pending rather than being resolved
    /// against something that cannot answer. The store's `journal_behind`
    /// counter is refreshed from the report.
    ///
    /// # Errors
    ///
    /// Cancellation ([`ChunkError::Cancelled`]) and the fatal control/catalog
    /// refusals of the recovery matrix; unreachable members and heads are not
    /// errors and show up in the report as left pending.
    pub async fn recover(
        &self,
        now_ms: u64,
        stale_before_ms: u64,
        cancel: CancellationToken,
    ) -> Result<RecoveryReport, ChunkError> {
        if cancel.is_cancelled() {
            return Err(ChunkError::Cancelled);
        }
        // stale multipart uploads are torn down before the T21 matrix: an
        // aborted upload takes its transaction to `aborted` locally, so the
        // matrix does not keep it for fs recovery
        let _ = self
            .sweep_stale_uploads(now_ms, stale_before_ms, cancel.clone())
            .await?;
        let mut options = RecoveryOptions::new(now_ms).with_stale_before(stale_before_ms);
        for member in self.fleet.members() {
            if member.lifecycle() == MemberLifecycle::Detached {
                continue;
            }
            let id = member.id().as_str().to_owned();
            options = options.with_member(id.clone(), Arc::clone(member.store()));
            options = options.with_fingerprint(id, member_endpoint_fingerprint(member.spec()));
        }
        let catalog = Arc::clone(&self.catalog);
        let plane = Arc::clone(&self.plane);
        let token = cancel.clone();
        let report = offload::with_exclusive_catalog(catalog, move |catalog| {
            Box::pin(async move {
                s3drive_transaction::recover(catalog, &plane, &options, token)
                    .await
                    .map_err(ChunkError::from)
            })
        })
        .await?;
        self.journal_behind
            .store(report.journal_behind, Ordering::SeqCst);
        Ok(report)
    }

    /// Clean close: write the signed catalog snapshot at the current
    /// `pool_state.seq` (design §4.6: a snapshot on clean close).
    ///
    /// The snapshot body is built from the local catalog under one short lock
    /// and written to the control plane without holding it. A failed snapshot
    /// increments the behind counter and is returned as an error; a journal
    /// record that could not be appended during a commit is left to recovery
    /// and visible through [`ChunkStore::journal_behind`].
    ///
    /// # Errors
    ///
    /// [`ChunkError::Cancelled`], a catalog read or body validation refusal, or
    /// the control plane's own write refusal.
    pub async fn close(&self, _now_ms: u64, cancel: CancellationToken) -> Result<(), ChunkError> {
        self.write_catalog_snapshot(cancel).await
    }

    /// Build and write one signed catalog snapshot; resets the mutation counter
    /// on success and counts a behind attempt on failure.
    pub(super) async fn write_catalog_snapshot(
        &self,
        cancel: CancellationToken,
    ) -> Result<(), ChunkError> {
        if cancel.is_cancelled() {
            return Err(ChunkError::Cancelled);
        }
        let (seq, body) = {
            let guard = self.catalog.lock().unwrap_or_else(PoisonError::into_inner);
            let seq = guard.seq().map_err(ChunkError::Catalog)?;
            let body = catalog_snapshot_body(&guard).map_err(ChunkError::Txn)?;
            (seq, body)
        };
        match self.plane.write_catalog_snapshot(seq, &body, cancel).await {
            Ok(()) => {
                self.mutations.store(0, Ordering::SeqCst);
                Ok(())
            }
            Err(error) => {
                self.note_behind();
                Err(ChunkError::Control(error))
            }
        }
    }

    /// Count one committed mutation and write a snapshot once the
    /// `[pool.metadata].snapshot_every_mutations` threshold is reached.
    ///
    /// A failed snapshot does not fail the commit that triggered it: the
    /// behind counter records it and the next commit or [`Self::close`] tries
    /// again.
    pub(crate) async fn note_mutation(&self, _now_ms: u64, cancel: &CancellationToken) {
        let count = self
            .mutations
            .fetch_add(1, Ordering::SeqCst)
            .saturating_add(1);
        let threshold = u64::from(self.snapshot_every.max(1));
        if count < threshold {
            return;
        }
        let _ = self.write_catalog_snapshot(cancel.clone()).await;
    }
}
