//! Transaction records on the control member: `CreateNew` at PREPARE,
//! `If-Match` for updates, and read-back resolution of a lost answer.

use bytes::Bytes;
use s3drive_core::{Etag, WriteCondition};
use tokio_util::sync::CancellationToken;

use crate::MAX_TXN_BYTES;
use crate::control::{ChunkControlPlane, ensure, etag_of, is_condition_failure};
use crate::errors::{ControlError, Result, preview};
use crate::records::TxnRecord;

impl ChunkControlPlane {
    /// Write one transaction record: `CreateNew` at PREPARE, `If-Match` for
    /// updates, never unconditional. Returns the etag the record landed at.
    ///
    /// A condition failure is read back: if the stored record is exactly this
    /// one (the lost answer) its etag is returned, otherwise the write is
    /// [`ControlError::PreconditionFailed`].
    ///
    /// # Errors
    ///
    /// The record's own validation errors, [`ControlError::InvalidKey`] for
    /// an id that cannot name a key, [`ControlError::PreconditionFailed`] for
    /// a different record already at the key or a vanished record,
    /// [`ControlError::Cancelled`], and storage failures.
    pub async fn write_txn(
        &self,
        rec: &TxnRecord,
        prev_etag: Option<&Etag>,
        cancel: CancellationToken,
    ) -> Result<Etag> {
        ensure(&cancel)?;
        let key = self.txn_key(&rec.id)?;
        let body = Bytes::from(rec.to_json()?);
        let condition = match prev_etag {
            None => WriteCondition::CreateNew,
            Some(etag) => WriteCondition::MatchEtag(etag.clone()),
        };
        match self.put_conditional(&key, body, condition, &cancel).await {
            Ok(outcome) => etag_of(&key, &outcome.revision.etag),
            Err(error) if is_condition_failure(&error) => {
                match self.read_txn(&rec.id, cancel.clone()).await? {
                    Some((stored, stored_etag)) if stored == *rec => Ok(stored_etag),
                    Some(_) => Err(ControlError::PreconditionFailed {
                        key,
                        reason: "the transaction record already holds a different record"
                            .to_owned(),
                    }),
                    None => Err(ControlError::PreconditionFailed {
                        key,
                        reason: "the conditional write failed on a vanished transaction record"
                            .to_owned(),
                    }),
                }
            }
            Err(error) => Err(error),
        }
    }

    /// Read one transaction record plus the etag it was read at.
    ///
    /// # Errors
    ///
    /// [`ControlError::TooLarge`] over [`MAX_TXN_BYTES`], the record's own
    /// parse errors, [`ControlError::Corrupt`] when the record names another
    /// transaction than the key or the answer carries no etag,
    /// [`ControlError::InvalidKey`] for a bad id, [`ControlError::Cancelled`],
    /// and storage failures.
    pub async fn read_txn(
        &self,
        txn_id: &str,
        cancel: CancellationToken,
    ) -> Result<Option<(TxnRecord, Etag)>> {
        ensure(&cancel)?;
        let key = self.txn_key(txn_id)?;
        let Some((data, etag)) = self
            .read_capped(&key, "transaction record", MAX_TXN_BYTES, &cancel)
            .await?
        else {
            return Ok(None);
        };
        let record = TxnRecord::from_json(&data)?;
        if record.id != txn_id {
            return Err(ControlError::Corrupt {
                what: format!("transaction record {key}"),
                reason: format!(
                    "the record names transaction {:?}, not {txn_id:?}",
                    preview(&record.id)
                ),
            });
        }
        let etag = etag.ok_or_else(|| ControlError::Corrupt {
            what: format!("transaction record {key}"),
            reason: "the member's answer carries no etag to write against".to_owned(),
        })?;
        Ok(Some((record, etag)))
    }
}
