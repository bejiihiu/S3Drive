//! The multipart commit: cut the staged file into parts, send the ones the
//! provider does not have, complete with a checksum.
//!
//! ## what makes it resumable
//!
//! A multipart upload is a sequence of calls, and a crash between any two of
//! them is the normal case this code is written for, not the exception. The
//! journal carries the upload id, the layout the parts were cut with, and every
//! part the provider accepted (see `s3drive_metadata::PartRecord`), so the next
//! attempt can ask `ListParts` what is really there and send only the rest.
//!
//! Two rules follow from that:
//!
//! - a **part failure keeps the upload**. The parts that landed are worth
//!   something: the retry (or the next start's recovery) sends the missing part
//!   instead of the whole object. The upload is forgotten only when it cannot
//!   be continued — the provider does not know it, or the file has to be cut
//!   differently — and then it is aborted before a new one is started.
//! - a **complete failure aborts the upload**. A condition that failed, a
//!   checksum the provider rejected, or an answer that never arrived: none of
//!   those get better by completing the same upload again, and leaving it alive
//!   would only collect invisible parts.
//!
//! ## the checksum
//!
//! When the endpoint confirmed SHA-256, every part goes out with its digest and
//! the complete carries the checksum of those digests — the composite value S3
//! defines for a multipart object, and the only SHA-256 form a provider
//! validates (full-object SHA-256 does not exist for multipart uploads). The
//! value comes from the journal, not from re-reading staging: the digests of
//! parts uploaded before a crash are already recorded there.
//!
//! An endpoint that never confirmed SHA-256 gets no checksums at all: a value
//! a provider silently ignores is worse than none, and a wrong one fails a
//! complete that would otherwise have landed.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::SystemTime;

use futures_util::stream::{FuturesUnordered, StreamExt};
use s3drive_core::{
    Checksum, ChecksumAlgorithm, CompletedPart, Etag, MAX_PART_NUMBER, ObjectKey, PartInfo,
    PartNumber, Revision as StorageRevision, UploadId, WriteCondition,
};
use s3drive_metadata::{MultipartProgress, PartRecord};
use s3drive_namespace::EntryRecord;
use s3drive_storage::{
    AbortMultipartRequest, CompleteMultipartRequest, CreateMultipartRequest, ListPartsRequest,
    StorageError, UploadPartRequest,
};
use sha2::Digest as _;
use tokio::sync::Semaphore;
use uuid::Uuid;

use crate::engine::Inner;
use crate::error::{FsError, Result};
use crate::staging::Staging;

/// The algorithm this engine sends when a provider confirms it.
const PARTS_CHECKSUM: ChecksumAlgorithm = ChecksumAlgorithm::Sha256;

/// How many bytes go into part `number` of a file cut with `part_size`, or
/// `None` once the numbering runs past the end of the file.
pub(crate) fn part_span(size: u64, part_size: u64, number: u32) -> Option<(u64, u64)> {
    let start = u64::from(number.checked_sub(1)?).checked_mul(part_size)?;
    if start >= size {
        return None;
    }
    Some((start, (size - start).min(part_size)))
}

/// How many parts a file of `size` bytes is cut into. `0` never reaches the
/// multipart path (an upload with no parts is rejected by every provider).
pub(crate) fn part_count(size: u64, part_size: u64) -> u32 {
    if size == 0 || part_size == 0 {
        return 0;
    }
    u32::try_from(size.div_ceil(part_size)).unwrap_or(u32::MAX)
}

/// Refuse a cut that runs past the provider's last part number.
///
/// This is its own function because it is the one thing that has to happen
/// *before* `create_multipart`. An upload that has started is 10 000 parts (the
/// first 312.5 GiB of the file, at the cut this used to default to) away from
/// learning the same thing; what it leaves behind is an upload the journal
/// keeps for a resume, so every later attempt walks those parts again and fails
/// on the same number. A file above `part_size * 10 000` cannot be committed by
/// any provider we talk to, so it is refused while nothing has left the machine.
pub(crate) fn too_many_parts(size: u64, part_size: u64) -> Option<FsError> {
    if part_count(size, part_size) <= MAX_PART_NUMBER {
        return None;
    }
    Some(FsError::TooManyParts {
        size,
        part_size,
        max: MAX_PART_NUMBER,
        needed: size.div_ceil(u64::from(MAX_PART_NUMBER)),
    })
}

/// Two etags naming the same part: providers quote them inconsistently between
/// `UploadPart` and `ListParts`, so the comparison is on the bare value.
fn same_etag(left: &str, right: &str) -> bool {
    left.trim().trim_matches('"') == right.trim().trim_matches('"')
}

impl Inner {
    /// Upload the staged content through the multipart lifecycle, resuming the
    /// operation's upload when it is still usable.
    pub(crate) async fn upload_multipart(
        &self,
        entry: &EntryRecord,
        staging: &mut Staging,
        key: ObjectKey,
        condition: WriteCondition,
        journal: Uuid,
        progress: &MultipartProgress,
    ) -> Result<StorageRevision> {
        let size = staging.size;
        // the provider numbers parts 1..=10000 and stops there: a cut that runs
        // past that is refused while nothing has been created, not after 10 000
        // parts have gone up and the next number is rejected
        if let Some(refusal) = too_many_parts(size, self.config.part_size) {
            return Err(refusal);
        }
        let algorithm = self.multipart_checksum();
        let (upload_id, mut done) = match self.resume_upload(&key, size, progress).await? {
            Some((upload_id, done)) => (upload_id, done),
            None => {
                if progress.is_resumable() {
                    // nothing to continue: either the provider forgot the
                    // upload or the file has to be cut differently now
                    self.abandon_multipart(journal, &key, progress).await;
                }
                let upload_id = self.start_multipart(journal, &key, size, algorithm).await?;
                (upload_id, BTreeMap::new())
            }
        };
        // an upload whose parts were sent without checksums (an older attempt, a
        // provider probed since) stays that way: mixing digests into one upload
        // is how a provider ends up with parts it can neither combine nor
        // validate
        let algorithm = algorithm.filter(|_| done.values().all(|record| record.checksum.is_some()));
        let upload = Upload {
            key,
            upload_id,
            journal,
            algorithm,
        };

        if let Err(error) = self
            .send_missing_parts(entry, staging, &upload, &mut done)
            .await
        {
            // the upload survives this: the parts it does hold are the whole
            // point of resuming, and the journal already names them
            tracing::warn!(
                upload = %upload.upload_id.as_str(),
                error = %error,
                "a part of the multipart upload failed; the upload is kept for a resume"
            );
            return Err(error);
        }

        let parts = completed_parts(&done)?;
        let checksum = self.composite_checksum(&done);
        let complete = CompleteMultipartRequest {
            key: upload.key.clone(),
            upload_id: upload.upload_id.clone(),
            parts,
            condition,
            checksum,
        };
        match self
            .bounded("complete_multipart", |cancel| {
                self.store.complete_multipart(complete, cancel)
            })
            .await
        {
            Ok(outcome) => Ok(outcome.revision),
            Err(error) => {
                // a complete that failed is not completed a second time: the
                // condition, the checksum and the upload id are all spent
                self.forget_upload(upload.journal, &upload.key, &upload.upload_id)
                    .await;
                Err(error)
            }
        }
    }

    /// The upload the journal points at, if the provider still knows it and its
    /// parts are the ones a commit of this file would have produced.
    async fn resume_upload(
        &self,
        key: &ObjectKey,
        size: u64,
        progress: &MultipartProgress,
    ) -> Result<Option<(UploadId, BTreeMap<u32, PartRecord>)>> {
        let Some(recorded) = progress.upload_id.as_deref() else {
            return Ok(None);
        };
        if !progress.matches_layout(size, self.config.part_size) {
            // same upload, different boundaries: its parts assemble a
            // different file
            return Ok(None);
        }
        let upload_id = UploadId::new(recorded.to_owned())?;
        let listed = match self.list_parts_all(key, &upload_id).await {
            Ok(listed) => listed,
            Err(FsError::Storage(StorageError::NoSuchUpload(_)))
            | Err(FsError::Storage(StorageError::NotFound { .. })) => {
                tracing::info!(
                    object_key = key.as_str(),
                    upload = %upload_id.as_str(),
                    "the recorded multipart upload is gone; starting a new one"
                );
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let mut done = BTreeMap::new();
        for part in listed {
            let number = part.part_number.get();
            let Some(record) = progress.part(number) else {
                continue;
            };
            let unchanged = part.size == record.size
                && part
                    .etag
                    .as_ref()
                    .is_some_and(|etag| same_etag(etag.as_str(), &record.etag));
            if unchanged {
                done.insert(number, record.clone());
            } else {
                tracing::warn!(
                    part = number,
                    "a part the journal remembers does not match the provider's; it will be sent again"
                );
            }
        }
        Ok(Some((upload_id, done)))
    }

    /// Every part of the upload, page by page.
    async fn list_parts_all(&self, key: &ObjectKey, upload_id: &UploadId) -> Result<Vec<PartInfo>> {
        let mut parts = Vec::new();
        let mut marker: Option<PartNumber> = None;
        loop {
            let mut request = ListPartsRequest::new(key.clone(), upload_id.clone());
            request.part_number_marker = marker;
            let page = self
                .bounded("list_parts", |cancel| {
                    self.store.list_parts(request, cancel)
                })
                .await?;
            parts.extend(page.parts);
            match page.next_part_number_marker {
                // a provider that truncates without moving the marker would
                // loop forever; one repeated page means we have seen it all
                Some(next) if page.is_truncated && marker.as_ref() != Some(&next) => {
                    marker = Some(next);
                }
                _ => break,
            }
        }
        Ok(parts)
    }

    /// Create an upload and journal it, so a crash from here on can continue
    /// this one instead of starting a second.
    async fn start_multipart(
        &self,
        journal: Uuid,
        key: &ObjectKey,
        size: u64,
        algorithm: Option<ChecksumAlgorithm>,
    ) -> Result<UploadId> {
        let mut request = CreateMultipartRequest::new(key.clone());
        request.checksum_algorithm = algorithm;
        let upload_id = self
            .bounded("create_multipart", |cancel| {
                self.store.create_multipart(request, cancel)
            })
            .await?
            .upload_id;
        {
            let mut index = self.index.lock().await;
            index.set_journal_multipart(
                journal,
                upload_id.as_str(),
                size,
                self.config.part_size,
                SystemTime::now(),
            )?;
        }
        Ok(upload_id)
    }

    /// Send every part the upload does not have yet, journaling each success.
    /// `done` is the upload's current content by part number.
    async fn send_missing_parts(
        &self,
        entry: &EntryRecord,
        staging: &mut Staging,
        upload: &Upload,
        done: &mut BTreeMap<u32, PartRecord>,
    ) -> Result<()> {
        let size = staging.size;
        let total = part_count(size, self.config.part_size);
        if total == 0 {
            return Err(FsError::InvalidConfig(
                "a multipart commit of an empty file has no parts".to_owned(),
            ));
        }
        // the window is the semaphore: a part is read out of staging only with a
        // permit in hand, so `part_concurrency` bounds both the calls on the
        // wire and the bytes in flight
        let limit = self.config.part_concurrency.max(1);
        let permits = Arc::new(Semaphore::new(limit));
        let mut uploading: FuturesUnordered<_> = FuturesUnordered::new();
        let mut next = 1u32;
        loop {
            while next <= total && uploading.len() < limit {
                let number = next;
                next += 1;
                if done.contains_key(&number) {
                    // the provider has it, at the size and etag the journal
                    // recorded: sending it again would be the whole re-upload
                    // this path exists to avoid
                    continue;
                }
                let (offset, len) =
                    part_span(size, self.config.part_size, number).ok_or_else(|| {
                        FsError::InvalidConfig(format!(
                            "part {number} does not fit a {size}-byte file cut in \
                             {}-byte parts",
                            self.config.part_size
                        ))
                    })?;
                let chunk_len = usize::try_from(len)
                    .map_err(|_| FsError::InvalidConfig("part does not fit usize".to_owned()))?;
                let data = self
                    .read_range(entry, Some(&mut *staging), offset, chunk_len)
                    .await?;
                if data.len() != chunk_len {
                    return Err(FsError::Unsupported(format!(
                        "assembled {} bytes for a {chunk_len}-byte part",
                        data.len()
                    )));
                }
                let part_number = PartNumber::new(number)?;
                let checksum = checksum_of(upload.algorithm, &data);
                let permit = Arc::clone(&permits).acquire_owned().await.map_err(|_| {
                    FsError::Unsupported("the part semaphore was closed".to_owned())
                })?;
                let part_key = upload.key.clone();
                let part_upload = upload.upload_id.clone();
                let record_checksum = checksum.as_ref().map(|c| c.value().to_owned());
                uploading.push(async move {
                    let _active = crate::observe::upload_active();
                    let mut request =
                        UploadPartRequest::new(part_key, part_upload, part_number, data);
                    request.checksum = checksum;
                    let result = self
                        .bounded("upload_part", |cancel| {
                            self.store.upload_part(request, cancel)
                        })
                        .await;
                    drop(permit);
                    result.map(|uploaded| PartRecord {
                        part_number: number,
                        etag: uploaded.etag.as_str().to_owned(),
                        size: len,
                        checksum: record_checksum,
                    })
                });
            }
            match uploading.next().await {
                Some(record) => {
                    let record = record?;
                    {
                        let mut index = self.index.lock().await;
                        index.record_journal_part(upload.journal, &record, SystemTime::now())?;
                    }
                    done.insert(record.part_number, record);
                }
                None => break,
            }
        }
        Ok(())
    }

    /// Forget an upload and its journal record: abort best-effort, clear the
    /// state. A crash between the two leaves an upload the grace sweep picks
    /// up, never a journal record pointing at an aborted upload.
    pub(crate) async fn abandon_multipart(
        &self,
        journal: Uuid,
        key: &ObjectKey,
        progress: &MultipartProgress,
    ) {
        if let Some(raw) = progress.upload_id.as_deref() {
            match UploadId::new(raw.to_owned()) {
                Ok(upload_id) => self.forget_upload(journal, key, &upload_id).await,
                Err(error) => {
                    tracing::warn!(error = %error, "the journal holds an unusable upload id");
                    self.clear_multipart(journal).await;
                }
            }
        }
    }

    /// Abort the upload, then clear the journal's record of it.
    async fn forget_upload(&self, journal: Uuid, key: &ObjectKey, upload_id: &UploadId) {
        self.abort_upload(key, upload_id).await;
        self.clear_multipart(journal).await;
    }

    async fn clear_multipart(&self, journal: Uuid) {
        let mut index = self.index.lock().await;
        if let Err(error) = index.clear_journal_multipart(journal, SystemTime::now()) {
            tracing::warn!(error = %error, "clearing the journal's multipart state failed");
        }
    }

    /// Best-effort abort of a multipart upload nothing will complete. The
    /// failure that brought us here is the one the caller gets, so an abort
    /// that also fails is a warning and never a replacement error.
    async fn abort_upload(&self, key: &ObjectKey, upload_id: &UploadId) {
        if let Err(abort) = self
            .bounded("abort_multipart", |cancel| {
                self.store.abort_multipart(
                    AbortMultipartRequest {
                        key: key.clone(),
                        upload_id: upload_id.clone(),
                    },
                    cancel,
                )
            })
            .await
        {
            tracing::warn!(error = %abort, "aborting a multipart upload failed");
        }
    }

    /// The checksum algorithm parts are sent with, when the endpoint confirmed
    /// one. `None` means no checksum anywhere: not on a part, not on the
    /// complete.
    fn multipart_checksum(&self) -> Option<ChecksumAlgorithm> {
        self.store
            .capabilities()
            .supports_checksum(PARTS_CHECKSUM)
            .then_some(PARTS_CHECKSUM)
    }

    /// The composite checksum of a multipart object: SHA-256 over the raw
    /// digests of its parts, base64 — the value S3 documents for a multipart
    /// object and validates at complete time.
    ///
    /// `None` when the endpoint confirmed nothing, or when any part has no
    /// recorded digest (a part sent before the provider was probed): an object
    /// checksum computed from part of the object would be a lie the provider
    /// then rejects.
    fn composite_checksum(&self, done: &BTreeMap<u32, PartRecord>) -> Option<Checksum> {
        self.multipart_checksum()?;
        let mut hasher = sha2::Sha256::new();
        for record in done.values() {
            let raw = s3drive_utils::base64_decode(record.checksum.as_deref()?).ok()?;
            hasher.update(raw);
        }
        let digest = s3drive_utils::base64_encode(&hasher.finalize());
        Checksum::new(PARTS_CHECKSUM, digest).ok()
    }
}

/// One attempt at writing an object through a multipart upload: the three names
/// every call in the loop needs, plus the checksum algorithm to attach.
struct Upload {
    key: ObjectKey,
    upload_id: UploadId,
    journal: Uuid,
    algorithm: Option<ChecksumAlgorithm>,
}

/// The part list a complete takes: ascending, etag spellings the provider gave.
fn completed_parts(done: &BTreeMap<u32, PartRecord>) -> Result<Vec<CompletedPart>> {
    done.values()
        .map(|record| {
            Ok(CompletedPart::new(
                PartNumber::new(record.part_number)?,
                Etag::new(record.etag.clone())?,
            ))
        })
        .collect()
}

/// The digest of one part, base64, when there is an algorithm to send it with.
fn checksum_of(algorithm: Option<ChecksumAlgorithm>, data: &[u8]) -> Option<Checksum> {
    let algorithm = algorithm?;
    let digest = s3drive_utils::base64_encode(&sha2::Sha256::digest(data));
    Checksum::new(algorithm, digest).ok()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn a_file_is_cut_into_consecutive_parts() {
        // 2 parts and a short tail
        assert_eq!(part_count(12, 5), 3);
        assert_eq!(part_span(12, 5, 1), Some((0, 5)));
        assert_eq!(part_span(12, 5, 2), Some((5, 5)));
        assert_eq!(part_span(12, 5, 3), Some((10, 2)));
        assert_eq!(part_span(12, 5, 4), None, "past the end");

        // exactly one full part
        assert_eq!(part_count(10, 5), 2);
        assert_eq!(part_span(10, 5, 2), Some((5, 5)));

        // an empty file has no parts at all
        assert_eq!(part_count(0, 5), 0);
        assert_eq!(part_span(0, 5, 1), None);
        // part 0 does not exist
        assert_eq!(part_span(12, 5, 0), None);
    }

    /// The last part number is a wall: 10 000 parts fit, 10 001 do not, and the
    /// refusal names the size, the cut, the limit and a cut that would fit. This
    /// is the check that runs before `create_multipart`, so its boundary is the
    /// one thing standing between a big file and 10 000 wasted parts.
    #[test]
    fn a_cut_past_the_last_part_number_is_refused() {
        let part = 5 * 1024 * 1024;
        let ceiling = u64::from(MAX_PART_NUMBER) * part;
        assert!(
            too_many_parts(ceiling, part).is_none(),
            "10000 parts are exactly what a provider takes"
        );
        assert!(
            too_many_parts(0, part).is_none(),
            "an empty file has no parts"
        );

        let refusal = too_many_parts(ceiling + 1, part).expect("one byte more needs part 10001");
        let text = refusal.to_string();
        match refusal {
            FsError::TooManyParts {
                size,
                part_size,
                max,
                needed,
            } => {
                assert_eq!(size, ceiling + 1);
                assert_eq!(part_size, part);
                assert_eq!(max, MAX_PART_NUMBER);
                assert_eq!(needed, part + 1, "the smallest cut that would fit");
            }
            other => panic!("expected a typed part-count refusal, got {other:?}"),
        }
        assert!(text.contains("10000"), "{text}");
        assert!(text.contains("multipart.part_size"), "{text}");
        assert!(text.contains("nothing was uploaded"), "{text}");
    }

    /// The default document's two numbers: 1 TiB at the old 32 MiB cut needed
    /// 32 768 parts, at the new 128 MiB cut it needs 8 192.
    #[test]
    fn the_documents_own_numbers_are_inside_the_limit() {
        let tebibyte = 1024 * 1024 * 1024 * 1024;
        assert!(
            too_many_parts(tebibyte, 32 * 1024 * 1024).is_some(),
            "32 MiB parts cover 312.5 GiB, not a terabyte"
        );
        assert!(
            too_many_parts(tebibyte, 128 * 1024 * 1024).is_none(),
            "that is what the 128 MiB default is for"
        );
        assert_eq!(part_count(tebibyte, 128 * 1024 * 1024), 8_192);
    }

    #[test]
    fn etags_compare_without_their_quotes() {
        assert!(same_etag("\"abc\"", "abc"));
        assert!(same_etag(" \"abc\" ", "\"abc\""));
        assert!(!same_etag("\"abc\"", "\"abd\""));
    }

    #[test]
    fn a_part_digest_is_base64_sha256() {
        assert_eq!(checksum_of(None, b"anything"), None);
        let checksum = checksum_of(Some(ChecksumAlgorithm::Sha256), b"hello world").unwrap();
        assert_eq!(checksum.clone().algorithm(), ChecksumAlgorithm::Sha256);
        assert_eq!(
            checksum.value(),
            "uU0nuZNNPgilLlLX2n2r+sSE7+N6U4DukIj3rOLvzek="
        );
    }
}
