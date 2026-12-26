//! The head pointer: one small strict-JSON record per file, created with
//! `CreateNew`, updated with `If-Match`, monotonic in generation.

use bytes::Bytes;
use s3drive_core::{Etag, WriteCondition};
use s3drive_manifest::{FileRef, HeadRecord};
use tokio_util::sync::CancellationToken;

use crate::MAX_HEAD_BYTES;
use crate::control::{ChunkControlPlane, ensure, etag_of, is_condition_failure};
use crate::errors::{ControlError, Result, preview};

impl ChunkControlPlane {
    /// Read one file's head record plus the etag it was read at.
    ///
    /// The JSON is parsed strictly (unknown fields, duplicate fields, trailing
    /// data, a newer format and bad field shapes are all refused), the epoch
    /// must be this plane's, and the record must name the file the key names.
    ///
    /// # Errors
    ///
    /// [`ControlError::TooLarge`] over [`MAX_HEAD_BYTES`], the head's own parse
    /// errors ([`ControlError::Manifest`]), [`ControlError::StaleEpoch`] for
    /// another epoch, [`ControlError::Corrupt`] for a head under the wrong key
    /// or an answer without an etag, [`ControlError::Cancelled`], and storage
    /// failures.
    pub async fn read_head(
        &self,
        file_ref: &FileRef,
        cancel: CancellationToken,
    ) -> Result<Option<(HeadRecord, Etag)>> {
        ensure(&cancel)?;
        let key = self.head_key(file_ref);
        let Some((data, etag)) = self
            .read_capped(&key, "head record", MAX_HEAD_BYTES, &cancel)
            .await?
        else {
            return Ok(None);
        };
        let head = HeadRecord::from_json(&data)?;
        if head.epoch != self.epoch {
            return Err(ControlError::StaleEpoch {
                seq: head.generation,
                expected: self.epoch.clone(),
                found: head.epoch,
            });
        }
        if head.file_ref != *file_ref {
            return Err(ControlError::Corrupt {
                what: format!("head record {key}"),
                reason: format!("the record names file {}, not {file_ref}", head.file_ref),
            });
        }
        if !head.deleted && head.manifest_key != self.manifest_key(file_ref, head.generation) {
            return Err(ControlError::Corrupt {
                what: format!("head record {key}"),
                reason: format!(
                    "manifest_key {:?} is not the key derived from the file ref and generation {}",
                    preview(&head.manifest_key),
                    head.generation
                ),
            });
        }
        let etag = etag.ok_or_else(|| ControlError::Corrupt {
            what: format!("head record {key}"),
            reason: "the member's answer carries no etag to write against".to_owned(),
        })?;
        Ok(Some((head, etag)))
    }

    /// Publish one file's head record and return the etag it landed at.
    ///
    /// With no `prev_etag` the write is `CreateNew`; with one it is
    /// `If-Match(prev_etag)` — never unconditional. The generation only
    /// grows: `prev_etag` names a live head and the record's generation must
    /// be that head's plus one. A condition failure is read back: if the head
    /// is already the one we meant to write (same file, epoch, generation,
    /// deleted flag, manifest SHA and size — the lost answer), its etag is
    /// returned; anything else is [`ControlError::PreconditionFailed`].
    ///
    /// # Errors
    ///
    /// [`ControlError::StaleEpoch`] for a record of another epoch, the head's
    /// own validation errors, [`ControlError::PreconditionFailed`] for a lost
    /// race, a generation that is not the next one, a rollback or a vanished
    /// head, [`ControlError::Cancelled`], and storage failures.
    pub async fn publish_head(
        &self,
        rec: &HeadRecord,
        prev_etag: Option<&Etag>,
        cancel: CancellationToken,
    ) -> Result<Etag> {
        ensure(&cancel)?;
        if rec.epoch != self.epoch {
            return Err(ControlError::StaleEpoch {
                seq: rec.generation,
                expected: self.epoch.clone(),
                found: rec.epoch.clone(),
            });
        }
        let key = self.head_key(&rec.file_ref);
        let body = Bytes::from(rec.to_json()?);
        if prev_etag.is_none() && rec.generation != 1 {
            return Err(ControlError::PreconditionFailed {
                key,
                reason: format!(
                    "a CreateNew head must be generation 1, not {}",
                    rec.generation
                ),
            });
        }
        if let Some(prev) = prev_etag {
            match self.read_head(&rec.file_ref, cancel.clone()).await? {
                None => {
                    return Err(ControlError::PreconditionFailed {
                        key,
                        reason: "the head vanished before the conditional write".to_owned(),
                    });
                }
                Some((current, current_etag)) => {
                    if &current_etag != prev {
                        return resolve_head_conflict(&key, rec, &current, current_etag);
                    }
                    if current.generation.checked_add(1) != Some(rec.generation) {
                        return Err(ControlError::PreconditionFailed {
                            key,
                            reason: format!(
                                "generation {} must follow the current generation {}",
                                rec.generation, current.generation
                            ),
                        });
                    }
                }
            }
        }
        let condition = match prev_etag {
            None => WriteCondition::CreateNew,
            Some(etag) => WriteCondition::MatchEtag(etag.clone()),
        };
        match self.put_conditional(&key, body, condition, &cancel).await {
            Ok(outcome) => etag_of(&key, &outcome.revision.etag),
            Err(error) if is_condition_failure(&error) => {
                match self.read_head(&rec.file_ref, cancel.clone()).await? {
                    Some((current, current_etag)) => {
                        resolve_head_conflict(&key, rec, &current, current_etag)
                    }
                    None => Err(ControlError::PreconditionFailed {
                        key,
                        reason: "the conditional write failed and no head is there to resolve it"
                            .to_owned(),
                    }),
                }
            }
            Err(error) => Err(error),
        }
    }
}

/// Decide what a condition failure on a head write means: our own lost answer
/// (adopt its etag) or a real conflict / rollback (refuse with the reason).
fn resolve_head_conflict(
    key: &str,
    rec: &HeadRecord,
    current: &HeadRecord,
    current_etag: Etag,
) -> Result<Etag> {
    let ours = current.file_ref == rec.file_ref
        && current.epoch == rec.epoch
        && current.generation == rec.generation
        && current.deleted == rec.deleted
        && current.manifest_sha256 == rec.manifest_sha256
        && current.size == rec.size;
    if ours {
        return Ok(current_etag);
    }
    let reason = if current.generation > rec.generation {
        format!(
            "the head is already at generation {}, cannot roll back to generation {}",
            current.generation, rec.generation
        )
    } else if current.generation == rec.generation {
        format!(
            "the head at generation {} names manifest {:?}, not {:?}",
            current.generation,
            preview(&current.manifest_sha256),
            preview(&rec.manifest_sha256)
        )
    } else {
        format!(
            "the head is at generation {}, not behind generation {}",
            current.generation, rec.generation
        )
    };
    Err(ControlError::PreconditionFailed {
        key: key.to_owned(),
        reason,
    })
}
