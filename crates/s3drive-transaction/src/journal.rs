//! The keyed journal chain: one `CreateNew` record per file operation, linked
//! to its predecessor by a keyed MAC.
//!
//! A record at `<cp>/journal/<seq:020>.json` is
//! `{epoch, seq, kind, payload, prev_mac, mac}`. The MAC is
//! [`chain_mac`](s3drive_catalog::federation::control::chain_mac) over
//! `prev_mac || seq_be || signed`, where `signed` is canonical JSON of
//! `{epoch, kind, payload_base64}` — the same chain recipe the federation
//! control area used, so a record edited, removed or reordered by anything
//! that does not hold the chain key fails verification with
//! [`ControlError::ChainBroken`].

use s3drive_catalog::federation::control::chain_mac;
use s3drive_core::encoding::base64_encode;
use s3drive_core::{ReadCondition, WriteCondition};
use s3drive_storage::DeleteRequest;
use tokio_util::sync::CancellationToken;

use crate::control::{ChunkControlPlane, ensure, is_condition_failure, storage};
use crate::errors::{ControlError, Result, preview};
use crate::records::{JournalKind, JournalRecord, encode_journal, journal_signed};
use crate::{MAX_JOURNAL_PAYLOAD_BYTES, MAX_JOURNAL_RECORD_BYTES};

impl ChunkControlPlane {
    /// Append one journal record at the next sequence number and return it.
    ///
    /// The next seq is one past the highest record in the bucket, or — when
    /// the journal was compacted empty — one past the catalog snapshot's
    /// watermark. The predecessor's MAC is read (and verified) from the
    /// highest record, so a chain that is already broken refuses an append
    /// instead of growing on top of the hole. The write is `CreateNew`; the
    /// same record already there under the same MAC is our own lost answer
    /// and returns its seq, different contents is a forked chain
    /// ([`ControlError::RecordExists`]).
    ///
    /// A caller that holds the intended seq (the local `pool_state.seq` it
    /// just bumped) and wants a retry to land on the same record should use
    /// [`Self::append_journal_at`].
    ///
    /// # Errors
    ///
    /// [`ControlError::TooLarge`] over [`MAX_JOURNAL_PAYLOAD_BYTES`],
    /// [`ControlError::ChainBroken`] for an already broken predecessor,
    /// [`ControlError::RecordExists`] for a fork, [`ControlError::StaleEpoch`]
    /// when a stored record belongs to another epoch,
    /// [`ControlError::Cancelled`], and storage failures.
    pub async fn append_journal(
        &self,
        kind: JournalKind,
        payload: &[u8],
        cancel: CancellationToken,
    ) -> Result<u64> {
        ensure(&cancel)?;
        check_payload_size(payload)?;
        let (prev_mac, floor) = match self.journal_tip(&cancel).await? {
            Some((last, mac)) => (mac, last),
            None => {
                let snapshot_seq = self
                    .read_catalog_snapshot(cancel.clone())
                    .await?
                    .map_or(0, |snapshot| snapshot.seq);
                (String::new(), snapshot_seq)
            }
        };
        let seq = floor.checked_add(1).ok_or_else(|| ControlError::Corrupt {
            what: "journal".to_owned(),
            reason: "sequence number overflow".to_owned(),
        })?;
        self.write_journal_record(seq, kind, payload, prev_mac, cancel)
            .await
    }

    /// Write the journal record for `seq`, exactly there, chaining to
    /// `seq - 1`.
    ///
    /// This is the retry-safe door: a caller that bumped its local
    /// `pool_state.seq` to `seq` calls this, and calling it again after a
    /// lost answer adopts the record already at `seq` when its kind and
    /// payload are the same ([`ControlError::RecordExists`] otherwise). A
    /// `seq` that is neither the next one of the chain nor one past the
    /// catalog snapshot watermark is [`ControlError::PreconditionFailed`] —
    /// seq only moves forward one at a time.
    ///
    /// # Errors
    ///
    /// As [`Self::append_journal`], plus [`ControlError::PreconditionFailed`]
    /// for a seq that does not continue the chain and a null `seq` of 0.
    pub async fn append_journal_at(
        &self,
        seq: u64,
        kind: JournalKind,
        payload: &[u8],
        cancel: CancellationToken,
    ) -> Result<u64> {
        ensure(&cancel)?;
        check_payload_size(payload)?;
        let key = self.journal_record_key(seq);
        if seq == 0 {
            return Err(ControlError::PreconditionFailed {
                key,
                reason: "journal seq starts at 1".to_owned(),
            });
        }
        match self.journal_tip(&cancel).await? {
            Some((last, _)) if last == seq => {
                let existing = self
                    .read_journal_record(seq, cancel.clone())
                    .await?
                    .ok_or_else(|| ControlError::NotFound { key: key.clone() })?;
                if existing.kind == kind && existing.payload == payload {
                    Ok(seq)
                } else {
                    Err(ControlError::RecordExists { key })
                }
            }
            Some((last, mac)) if last.checked_add(1) == Some(seq) => {
                self.write_journal_record(seq, kind, payload, mac, cancel)
                    .await
            }
            Some((last, _)) if last > seq => Err(ControlError::PreconditionFailed {
                key,
                reason: format!("the journal is already at seq {last}"),
            }),
            Some((last, _)) => {
                // a gap: the predecessor was compacted. Only the record right
                // above the snapshot watermark may chain with an empty link.
                let snapshot_seq = self
                    .read_catalog_snapshot(cancel.clone())
                    .await?
                    .map_or(0, |snapshot| snapshot.seq);
                if seq.checked_sub(1) == Some(snapshot_seq) && snapshot_seq > last {
                    self.write_journal_record(seq, kind, payload, String::new(), cancel)
                        .await
                } else {
                    Err(ControlError::PreconditionFailed {
                        key,
                        reason: format!(
                            "seq {seq} does not follow the chain (the last record is {last})"
                        ),
                    })
                }
            }
            None => {
                let snapshot_seq = self
                    .read_catalog_snapshot(cancel.clone())
                    .await?
                    .map_or(0, |snapshot| snapshot.seq);
                if snapshot_seq.checked_add(1) != Some(seq) {
                    return Err(ControlError::PreconditionFailed {
                        key,
                        reason: format!(
                            "seq {seq} does not start above the watermark {snapshot_seq}"
                        ),
                    });
                }
                self.write_journal_record(seq, kind, payload, String::new(), cancel)
                    .await
            }
        }
    }

    /// Read one journal record (verified against the chain key), or `None`
    /// when that seq holds no record.
    ///
    /// # Errors
    ///
    /// [`ControlError::TooLarge`] over [`MAX_JOURNAL_RECORD_BYTES`],
    /// [`ControlError::Corrupt`] for a bad shape, [`ControlError::ChainBroken`]
    /// when the record's own MAC does not verify or it names another seq,
    /// [`ControlError::StaleEpoch`] for another epoch, [`ControlError::Cancelled`],
    /// and storage failures.
    pub async fn read_journal_record(
        &self,
        seq: u64,
        cancel: CancellationToken,
    ) -> Result<Option<JournalRecord>> {
        ensure(&cancel)?;
        let key = self.journal_record_key(seq);
        let Some((data, _)) = self
            .read_capped(&key, "journal record", MAX_JOURNAL_RECORD_BYTES, &cancel)
            .await?
        else {
            return Ok(None);
        };
        let record = JournalRecord::from_json(&data)?;
        verify_journal(self, &record, seq)?;
        Ok(Some(record))
    }

    /// Every journal record past `seq`, oldest first, verified as one chain.
    ///
    /// Each record's own MAC is checked, and so is the link to the record
    /// before it. The first record of the answer is exempt from the link
    /// check (its predecessor may have been compacted away), never from its
    /// own MAC. A listed record that is gone is [`ControlError::NotFound`]; a
    /// gap or edit shows up as [`ControlError::ChainBroken`] on the first
    /// record that no longer links.
    ///
    /// # Errors
    ///
    /// [`ControlError::ChainBroken`], [`ControlError::StaleEpoch`],
    /// [`ControlError::UnexpectedKey`], [`ControlError::NotFound`],
    /// [`ControlError::ListingUnbounded`], [`ControlError::Cancelled`], and
    /// storage failures.
    pub async fn journal_since(
        &self,
        seq: u64,
        cancel: CancellationToken,
    ) -> Result<Vec<JournalRecord>> {
        ensure(&cancel)?;
        let wanted: Vec<u64> = self
            .journal_seqs(&cancel)
            .await?
            .into_iter()
            .filter(|found| *found > seq)
            .collect();
        // a record right above the watermark must be the very next seq: a hole
        // there means the snapshot and the chain disagree about what was
        // committed, and silently skipping it would restore an old state
        if let Some(&first) = wanted.first() {
            let expected = seq.checked_add(1).ok_or_else(|| ControlError::Corrupt {
                what: "journal".to_owned(),
                reason: "sequence number overflow".to_owned(),
            })?;
            if first != expected {
                return Err(ControlError::ChainBroken { seq: first });
            }
        }
        let mut records: Vec<JournalRecord> = Vec::with_capacity(wanted.len());
        for record_seq in wanted {
            let key = self.journal_record_key(record_seq);
            let record = self
                .read_journal_record(record_seq, cancel.clone())
                .await?
                .ok_or(ControlError::NotFound { key })?;
            records.push(record);
        }
        for pair in records.windows(2) {
            if pair[1].seq != pair[0].seq.saturating_add(1) || pair[1].prev_mac != pair[0].mac {
                return Err(ControlError::ChainBroken { seq: pair[1].seq });
            }
        }
        if let Some(first) = records.first() {
            if seq == 0 {
                // no snapshot below: the chain has to start from an empty link
                if !first.prev_mac.is_empty() {
                    return Err(ControlError::ChainBroken { seq: first.seq });
                }
            } else if !first.prev_mac.is_empty()
                && let Some(previous) = self.read_journal_record(seq, cancel.clone()).await?
                && previous.mac != first.prev_mac
            {
                // the watermark record is still there: the first record above
                // it must link to that exact MAC (a forged link is a break)
                return Err(ControlError::ChainBroken { seq: first.seq });
            }
        }
        Ok(records)
    }

    /// Delete journal records below `seq`, and only those. Returns how many
    /// went.
    ///
    /// Each delete is guarded by the etag the listing reported: a record
    /// that changed between listing and delete is left alone, not removed
    /// blindly. A record that already disappeared is not an error.
    ///
    /// # Errors
    ///
    /// [`ControlError::UnexpectedKey`], [`ControlError::ListingUnbounded`],
    /// [`ControlError::Cancelled`], and storage failures.
    pub async fn compact_before(&self, seq: u64, cancel: CancellationToken) -> Result<u32> {
        ensure(&cancel)?;
        let prefix = self.journal_prefix();
        let entries = self.list_entries(&prefix, &cancel).await?;
        let mut removed = 0u32;
        for entry in entries {
            let record_seq = seq_of_key(entry.key.as_str(), &prefix)?;
            if record_seq >= seq {
                continue;
            }
            ensure(&cancel)?;
            let mut request = DeleteRequest::new(entry.key.clone());
            request.condition = ReadCondition::new(entry.revision.etag.clone(), None);
            match self.store.delete(request, cancel.clone()).await {
                Ok(()) => removed += 1,
                Err(
                    s3drive_storage::StorageError::NotFound { .. }
                    | s3drive_storage::StorageError::PreconditionFailed
                    | s3drive_storage::StorageError::ConditionalConflict,
                ) => {}
                Err(error) => return Err(storage(error)),
            }
        }
        Ok(removed)
    }

    /// The highest verified journal record: `(seq, mac)`, or `None` when the
    /// journal holds no records.
    async fn journal_tip(&self, cancel: &CancellationToken) -> Result<Option<(u64, String)>> {
        let seqs = self.journal_seqs(cancel).await?;
        let Some(&last) = seqs.last() else {
            return Ok(None);
        };
        let previous = self
            .read_journal_record(last, cancel.clone())
            .await?
            .ok_or_else(|| ControlError::NotFound {
                key: self.journal_record_key(last),
            })?;
        Ok(Some((last, previous.mac)))
    }

    /// Sign, encode and `CreateNew` one journal record at `seq`.
    async fn write_journal_record(
        &self,
        seq: u64,
        kind: JournalKind,
        payload: &[u8],
        prev_mac: String,
        cancel: CancellationToken,
    ) -> Result<u64> {
        let payload_b64 = base64_encode(payload);
        let signed = journal_signed(&self.epoch, kind, &payload_b64)?;
        let mac = chain_mac(&self.key, &prev_mac, seq, &signed);
        let record = JournalRecord {
            epoch: self.epoch.clone(),
            seq,
            kind,
            payload: payload.to_vec(),
            prev_mac,
            mac,
        };
        let body = bytes::Bytes::from(encode_journal(&record)?);
        let key = self.journal_record_key(seq);
        match self
            .put_conditional(&key, body, WriteCondition::CreateNew, &cancel)
            .await
        {
            Ok(_) => Ok(seq),
            Err(error) if is_condition_failure(&error) => {
                match self
                    .read_capped(&key, "journal record", MAX_JOURNAL_RECORD_BYTES, &cancel)
                    .await?
                {
                    Some((data, _)) => match JournalRecord::from_json(&data) {
                        Ok(stored) if stored == record => Ok(seq),
                        _ => Err(ControlError::RecordExists { key }),
                    },
                    None => Err(ControlError::PreconditionFailed {
                        key,
                        reason: "the journal key vanished after the create-new write was refused"
                            .to_owned(),
                    }),
                }
            }
            Err(error) => Err(error),
        }
    }

    /// Every journal seq the prefix holds, ascending, page-bounded.
    pub(crate) async fn journal_seqs(&self, cancel: &CancellationToken) -> Result<Vec<u64>> {
        let prefix = self.journal_prefix();
        let entries = self.list_entries(&prefix, cancel).await?;
        let mut seqs = Vec::with_capacity(entries.len());
        for entry in entries {
            seqs.push(seq_of_key(entry.key.as_str(), &prefix)?);
        }
        seqs.sort_unstable();
        seqs.dedup();
        Ok(seqs)
    }
}

fn check_payload_size(payload: &[u8]) -> Result<()> {
    if payload.len() > MAX_JOURNAL_PAYLOAD_BYTES {
        return Err(ControlError::TooLarge {
            what: "journal payload",
            bytes: payload.len(),
            limit: MAX_JOURNAL_PAYLOAD_BYTES,
        });
    }
    Ok(())
}

/// Check one record against the chain key and the seq its key names.
fn verify_journal(plane: &ChunkControlPlane, record: &JournalRecord, key_seq: u64) -> Result<()> {
    if record.seq != key_seq {
        // the key names one seq and the body another: somebody moved a body
        return Err(ControlError::ChainBroken { seq: key_seq });
    }
    if record.epoch != plane.epoch {
        return Err(ControlError::StaleEpoch {
            seq: key_seq,
            expected: plane.epoch.clone(),
            found: record.epoch.clone(),
        });
    }
    // sign over the canonical spelling of the payload: a wire record whose
    // base64 differs from the canonical one cannot have our MAC
    let signed = journal_signed(&plane.epoch, record.kind, &base64_encode(&record.payload))?;
    let expected = chain_mac(&plane.key, &record.prev_mac, record.seq, &signed);
    if expected != record.mac {
        return Err(ControlError::ChainBroken { seq: key_seq });
    }
    Ok(())
}

/// The seq a journal key names, or a refusal for a key this plane did not
/// write.
fn seq_of_key(key: &str, prefix: &str) -> Result<u64> {
    let refused = || ControlError::UnexpectedKey { key: preview(key) };
    let digits = key
        .strip_prefix(prefix)
        .and_then(|rest| rest.strip_suffix(".json"))
        .filter(|digits| digits.len() == 20 && digits.bytes().all(|byte| byte.is_ascii_digit()))
        .ok_or_else(refused)?;
    digits.parse().map_err(|_| refused())
}
