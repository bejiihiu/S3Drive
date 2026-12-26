//! Stale multipart sweeps: abort uploads nobody touched inside the window,
//! and remove spool directories no open upload owns.
//!
//! `sweep_stale_uploads` is the explicit entry point; [`ChunkStore::recover`]
//! calls it before the T21 recovery matrix so a mount with `--sweep` (or a
//! normal recovery) does not leave abandoned uploads forever. An upload is
//! stale when `touched_at_ms < stale_before_ms` or stamped in the future
//! (`stale_uploads`); a fresh open upload is never touched. The sweep is
//! idempotent: a second call finds nothing to abort.

use std::collections::HashSet;

use s3drive_catalog::pool::UploadState;
use s3drive_catalog::pool::uploads::{open_uploads, stale_uploads};
use tokio_util::sync::CancellationToken;

use crate::errors::ChunkError;

use super::super::ChunkStore;
use super::abort::cleanup_upload;
use super::lock_multipart;

/// What one stale sweep did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StaleUploadSweep {
    /// Stale open uploads the sweep examined.
    pub examined: u64,
    /// Stale uploads aborted and forgotten.
    pub aborted: u64,
    /// Orphan spool directories removed.
    pub spool_removed: u64,
}

impl ChunkStore {
    /// Abort every open upload untouched since `stale_before_ms` (or stamped
    /// in the future) and remove spool directories that belong to no open
    /// upload.
    ///
    /// Fresh open uploads are left alone. Each stale upload is torn down the
    /// same way `abort_multipart` tears one down: local rows
    /// deleted (parts/chunks cascade), chunk reservations released, the
    /// multipart transaction aborted on both planes, the spool directory
    /// removed. The whole sweep runs under the store's multipart section so it
    /// never races an upload in flight.
    ///
    /// # Errors
    ///
    /// [`ChunkError::Cancelled`] when the token fires between uploads, a
    /// catalog refusal, or a spool-root refusal (a reparse point at the spool
    /// root is not followed).
    pub async fn sweep_stale_uploads(
        &self,
        now_ms: u64,
        stale_before_ms: u64,
        cancel: CancellationToken,
    ) -> Result<StaleUploadSweep, ChunkError> {
        ensure_cancelled(&cancel)?;
        let _guard = lock_multipart(self, &cancel)
            .await
            .map_err(ChunkError::Storage)?;
        let stale = self
            .catalog_read(|conn| stale_uploads(conn, stale_before_ms, now_ms))
            .map_err(ChunkError::Catalog)?;
        let mut report = StaleUploadSweep::default();
        for row in stale {
            ensure_cancelled(&cancel)?;
            if row.state != UploadState::Open {
                continue;
            }
            report.examined = report.examined.saturating_add(1);
            cleanup_upload(self, &row, now_ms, true, true, &cancel).await?;
            report.aborted = report.aborted.saturating_add(1);
        }
        let open = self
            .catalog_read(open_uploads)
            .map_err(ChunkError::Catalog)?;
        let live: HashSet<String> = open.into_iter().map(|row| row.upload_id).collect();
        report.spool_removed = u64::from(self.spool.remove_orphan_dirs(&live)?);
        Ok(report)
    }
}

fn ensure_cancelled(cancel: &CancellationToken) -> Result<(), ChunkError> {
    if cancel.is_cancelled() {
        Err(ChunkError::Cancelled)
    } else {
        Ok(())
    }
}
