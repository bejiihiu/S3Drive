//! The small-file commit: one conditional `PutObject`.
//!
//! A commit below [`crate::EngineConfig::put_threshold`] does not need the
//! multipart lifecycle. Three calls (create, upload, complete) and an
//! in-progress upload to sweep if the machine dies in the middle buy nothing
//! for a file that fits in one request, and the condition is evaluated exactly
//! once either way -- on the put here, on the complete there.
//!
//! The checksum is not decoration: a provider that advertises a checksum
//! algorithm checks the body it received against the one we claim, so a
//! truncated or reordered body fails at the endpoint instead of landing as a
//! corrupt object. When the capability was never probed we send nothing rather
//! than a value the provider would silently ignore.

use bytes::Bytes;
use s3drive_core::{
    Checksum, ChecksumAlgorithm, ObjectKey, Revision as StorageRevision, WriteCondition,
};
use s3drive_namespace::EntryRecord;
use s3drive_storage::{PutRequest, StorageError};
use sha2::Digest as _;

use crate::engine::Inner;
use crate::error::{FsError, Result};
use crate::staging::Staging;

impl Inner {
    /// Whether a commit of `size` bytes is small enough for one put.
    pub(crate) fn fits_one_put(&self, size: u64) -> bool {
        // an empty file is always a put: a multipart upload with no parts is
        // rejected by every provider, so there is nothing to choose
        size == 0 || (self.config.put_threshold > 0 && size <= self.config.put_threshold)
    }

    /// Upload the staged content as one conditional put and return the new
    /// revision. `size` is the file's logical size, so the read is exact.
    pub(crate) async fn upload_single(
        &self,
        entry: &EntryRecord,
        staging: &mut Staging,
        key: ObjectKey,
        condition: WriteCondition,
        size: u64,
    ) -> Result<StorageRevision> {
        let len = usize::try_from(size)
            .map_err(|_| FsError::InvalidConfig("a single put does not fit usize".to_owned()))?;
        let data = if size == 0 {
            Bytes::new()
        } else {
            let data = self.read_range(entry, Some(&mut *staging), 0, len).await?;
            if data.len() != len {
                return Err(FsError::Storage(StorageError::InvalidRequest(format!(
                    "assembled {} bytes for a {len}-byte single put",
                    data.len()
                ))));
            }
            data
        };
        let checksum = self.put_checksum(&data);
        let outcome = self
            .bounded("put", |cancel| {
                self.store.put(
                    PutRequest {
                        key,
                        data,
                        condition,
                        checksum,
                        content_type: None,
                    },
                    cancel,
                )
            })
            .await?;
        Ok(outcome.revision)
    }

    /// The checksum to send with a single put: SHA-256 when the endpoint
    /// confirmed it accepts one, `None` when it never said.
    fn put_checksum(&self, data: &[u8]) -> Option<Checksum> {
        if !self
            .store
            .capabilities()
            .supports_checksum(ChecksumAlgorithm::Sha256)
        {
            return None;
        }
        let digest = s3drive_utils::base64_encode(&sha2::Sha256::digest(data));
        // a base64 digest is non-empty and free of whitespace, so the only
        // way to fail here is a checksum type that stopped validating them
        Checksum::new(ChecksumAlgorithm::Sha256, digest).ok()
    }
}
