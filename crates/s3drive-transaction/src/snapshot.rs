//! File snapshot records, the signed catalog snapshot envelope, and the one
//! read a restore starts from.

use bytes::Bytes;
use s3drive_core::WriteCondition;
use s3drive_storage::{HeadRequest, StorageError};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use tokio_util::sync::CancellationToken;

use crate::control::{ChunkControlPlane, ensure, is_condition_failure, object_key, storage};
use crate::errors::{ControlError, Result};
use crate::snapshot_types::{
    CATALOG_SNAPSHOT_FORMAT_VERSION, CATALOG_SNAPSHOT_MAC_DOMAIN, CatalogSnapshot, RestoreReading,
    SnapshotRecord,
};
use crate::validate::{check_format, is_lower_hex64, probe_format, sha256_hex};
use crate::{MAX_CATALOG_SNAPSHOT_BYTES, MAX_SNAPSHOT_BYTES};

/// Room the catalog snapshot envelope (fixed fields, hex digests, braces)
/// adds on top of its body; the body cap leaves it.
const CATALOG_SNAPSHOT_ENVELOPE_ROOM: usize = 512;

#[derive(Serialize)]
struct CatalogSnapshotOut<'a> {
    format: u32,
    epoch: &'a str,
    seq: u64,
    sha256: &'a str,
    mac: &'a str,
    body: &'a RawValue,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogSnapshotWire<'a> {
    format: u32,
    epoch: String,
    seq: u64,
    sha256: String,
    mac: String,
    #[serde(borrow)]
    body: &'a RawValue,
}

impl ChunkControlPlane {
    /// Store one immutable file snapshot record (`CreateNew`).
    ///
    /// The same record already at the key is an idempotent adopt (a retry
    /// whose answer was lost); a different record under the same id is
    /// [`ControlError::AlreadyExists`]. The record's epoch must be this
    /// plane's.
    ///
    /// # Errors
    ///
    /// The record's own validation errors, [`ControlError::TooLarge`] over
    /// [`MAX_SNAPSHOT_BYTES`], [`ControlError::StaleEpoch`] for another epoch,
    /// [`ControlError::AlreadyExists`] for a taken id, [`ControlError::Cancelled`],
    /// and storage failures.
    pub async fn put_snapshot(
        &self,
        snap: &SnapshotRecord,
        cancel: CancellationToken,
    ) -> Result<()> {
        ensure(&cancel)?;
        if snap.epoch != self.epoch {
            return Err(ControlError::StaleEpoch {
                seq: 0,
                expected: self.epoch.clone(),
                found: snap.epoch.clone(),
            });
        }
        let key = self.snapshot_key(&snap.id)?;
        let body = Bytes::from(snap.to_json()?);
        match self
            .put_conditional(&key, body, WriteCondition::CreateNew, &cancel)
            .await
        {
            Ok(_) => Ok(()),
            Err(error) if is_condition_failure(&error) => {
                match self
                    .read_capped(&key, "snapshot record", MAX_SNAPSHOT_BYTES, &cancel)
                    .await?
                {
                    Some((data, _)) => match SnapshotRecord::from_json(&data) {
                        Ok(stored) if stored == *snap => Ok(()),
                        _ => Err(ControlError::AlreadyExists { key }),
                    },
                    None => Err(ControlError::PreconditionFailed {
                        key,
                        reason: "the snapshot key vanished after the create-new write was refused"
                            .to_owned(),
                    }),
                }
            }
            Err(error) => Err(error),
        }
    }

    /// Read one file snapshot record, or `None` when the id is unknown.
    ///
    /// The record is parsed strictly, its format and epoch are checked, and it
    /// must name the id the key names.
    ///
    /// # Errors
    ///
    /// [`ControlError::TooLarge`] over [`MAX_SNAPSHOT_BYTES`],
    /// [`ControlError::FormatTooNew`], [`ControlError::StaleEpoch`],
    /// [`ControlError::Corrupt`] for a record under the wrong id,
    /// [`ControlError::InvalidKey`] for a bad id, [`ControlError::Cancelled`],
    /// and storage failures.
    pub async fn get_snapshot(
        &self,
        id: &str,
        cancel: CancellationToken,
    ) -> Result<Option<SnapshotRecord>> {
        ensure(&cancel)?;
        let key = self.snapshot_key(id)?;
        let Some((data, _)) = self
            .read_capped(&key, "snapshot record", MAX_SNAPSHOT_BYTES, &cancel)
            .await?
        else {
            return Ok(None);
        };
        let record = SnapshotRecord::from_json(&data)?;
        if record.epoch != self.epoch {
            return Err(ControlError::StaleEpoch {
                seq: 0,
                expected: self.epoch.clone(),
                found: record.epoch,
            });
        }
        if record.id != id {
            return Err(ControlError::Corrupt {
                what: format!("snapshot record {key}"),
                reason: format!("the record names snapshot {:?}, not {id:?}", record.id),
            });
        }
        Ok(Some(record))
    }

    /// Write the signed catalog snapshot envelope for `seq` around `body`.
    ///
    /// `body` must be one compact JSON object (the catalog's own serialized
    /// snapshot); its exact bytes are embedded as the envelope's `body` field
    /// so the SHA-256 written in `sha256` can be checked against them on
    /// read. The MAC is `keyed_hash(key, b"s3drive chunk catalog snapshot
    /// v1" || epoch || seq_be || sha256_hex)`. Last writer wins, like the
    /// federation snapshot before it.
    ///
    /// # Errors
    ///
    /// [`ControlError::TooLarge`] when the body would push the envelope over
    /// the read cap, [`ControlError::Corrupt`] for a body that is not one
    /// compact JSON object, [`ControlError::Cancelled`], and storage failures.
    pub async fn write_catalog_snapshot(
        &self,
        seq: u64,
        body: &[u8],
        cancel: CancellationToken,
    ) -> Result<()> {
        ensure(&cancel)?;
        let limit = MAX_CATALOG_SNAPSHOT_BYTES.saturating_sub(CATALOG_SNAPSHOT_ENVELOPE_ROOM);
        if body.len() > limit {
            return Err(ControlError::TooLarge {
                what: "catalog snapshot body",
                bytes: body.len(),
                limit,
            });
        }
        let text = std::str::from_utf8(body).map_err(|error| ControlError::Corrupt {
            what: "catalog snapshot body".to_owned(),
            reason: format!("not UTF-8: {error}"),
        })?;
        let raw =
            RawValue::from_string(text.to_owned()).map_err(|error| ControlError::Corrupt {
                what: "catalog snapshot body".to_owned(),
                reason: format!("not JSON: {error}"),
            })?;
        if raw.get().as_bytes() != body {
            return Err(ControlError::Corrupt {
                what: "catalog snapshot body".to_owned(),
                reason: "the body must be one compact JSON object without surrounding whitespace"
                    .to_owned(),
            });
        }
        let trimmed = raw.get().as_bytes();
        if trimmed.first() != Some(&b'{') || trimmed.last() != Some(&b'}') {
            return Err(ControlError::Corrupt {
                what: "catalog snapshot body".to_owned(),
                reason: "the body must be a JSON object".to_owned(),
            });
        }
        let sha = sha256_hex(trimmed);
        let mac = self.key.mac(&[
            CATALOG_SNAPSHOT_MAC_DOMAIN,
            self.epoch.as_bytes(),
            &seq.to_be_bytes(),
            sha.as_bytes(),
        ]);
        let envelope = CatalogSnapshotOut {
            format: CATALOG_SNAPSHOT_FORMAT_VERSION,
            epoch: &self.epoch,
            seq,
            sha256: &sha,
            mac: &mac,
            body: raw.as_ref(),
        };
        let bytes = serde_json::to_vec(&envelope).map_err(|error| ControlError::Corrupt {
            what: "catalog snapshot envelope".to_owned(),
            reason: format!("cannot encode: {error}"),
        })?;
        let key = self.catalog_snapshot_key();
        self.put_conditional(
            &key,
            Bytes::from(bytes),
            WriteCondition::Unconditional,
            &cancel,
        )
        .await?;
        Ok(())
    }

    /// Read the catalog snapshot envelope, or `None` when the bucket holds
    /// none.
    ///
    /// Verifies the format, the epoch, the SHA-256 of the raw body bytes and
    /// the keyed MAC; the returned `body` is exactly the bytes that were
    /// written.
    ///
    /// # Errors
    ///
    /// [`ControlError::TooLarge`] over [`MAX_CATALOG_SNAPSHOT_BYTES`],
    /// [`ControlError::FormatTooNew`], [`ControlError::StaleEpoch`],
    /// [`ControlError::Corrupt`] for a bad envelope, a SHA-256 that does not
    /// match the body, or a MAC that does not verify under the chain key,
    /// [`ControlError::Cancelled`], and storage failures.
    pub async fn read_catalog_snapshot(
        &self,
        cancel: CancellationToken,
    ) -> Result<Option<CatalogSnapshot>> {
        ensure(&cancel)?;
        let key = self.catalog_snapshot_key();
        let Some((data, _)) = self
            .read_capped(
                &key,
                "catalog snapshot",
                MAX_CATALOG_SNAPSHOT_BYTES,
                &cancel,
            )
            .await?
        else {
            return Ok(None);
        };
        probe_format(
            "catalog snapshot envelope",
            &data,
            CATALOG_SNAPSHOT_FORMAT_VERSION,
        )?;
        let wire: CatalogSnapshotWire<'_> =
            serde_json::from_slice(&data).map_err(|error| ControlError::Corrupt {
                what: "catalog snapshot envelope".to_owned(),
                reason: format!("cannot parse: {error}"),
            })?;
        if wire.epoch != self.epoch {
            return Err(ControlError::StaleEpoch {
                seq: wire.seq,
                expected: self.epoch.clone(),
                found: wire.epoch,
            });
        }
        let body = wire.body.get().as_bytes();
        if !is_lower_hex64(&wire.sha256) {
            return Err(ControlError::Corrupt {
                what: "catalog snapshot".to_owned(),
                reason: "sha256 is not 64 lowercase hex".to_owned(),
            });
        }
        let actual = sha256_hex(body);
        if actual != wire.sha256 {
            return Err(ControlError::Corrupt {
                what: "catalog snapshot".to_owned(),
                reason: format!("body sha256 is {actual}, envelope says {}", wire.sha256),
            });
        }
        let expected_mac = self.key.mac(&[
            CATALOG_SNAPSHOT_MAC_DOMAIN,
            self.epoch.as_bytes(),
            &wire.seq.to_be_bytes(),
            wire.sha256.as_bytes(),
        ]);
        if wire.mac != expected_mac {
            return Err(ControlError::Corrupt {
                what: "catalog snapshot".to_owned(),
                reason: "the keyed MAC does not verify under the chain key".to_owned(),
            });
        }
        check_format(
            "catalog snapshot envelope",
            wire.format,
            CATALOG_SNAPSHOT_FORMAT_VERSION,
        )?;
        Ok(Some(CatalogSnapshot {
            format: wire.format,
            epoch: wire.epoch,
            seq: wire.seq,
            sha256: wire.sha256,
            mac: wire.mac,
            body: body.to_vec(),
        }))
    }

    /// What a restore reads: the verified catalog snapshot and the verified
    /// journal records above its watermark.
    ///
    /// `Ok(None)` means the bucket holds no signed catalog snapshot — records
    /// alone cannot rebuild a catalog. A bucket that still holds the old
    /// whole-object snapshot (`<prefix>/snapshot.json`) instead is refused
    /// with [`ControlError::LegacySnapshotUnsupported`].
    ///
    /// # Errors
    ///
    /// As [`Self::read_catalog_snapshot`], [`Self::journal_since`] and
    /// [`ControlError::LegacySnapshotUnsupported`].
    pub async fn read_for_restore(
        &self,
        cancel: CancellationToken,
    ) -> Result<Option<RestoreReading>> {
        ensure(&cancel)?;
        if let Some(snapshot) = self.read_catalog_snapshot(cancel.clone()).await? {
            let records = self.journal_since(snapshot.seq, cancel).await?;
            return Ok(Some(RestoreReading { snapshot, records }));
        }
        let legacy = self.legacy_snapshot_key();
        let request = HeadRequest::new(object_key(&legacy)?);
        match self.store.head(request, cancel.clone()).await {
            Ok(_) => Err(ControlError::LegacySnapshotUnsupported),
            Err(StorageError::NotFound { .. }) => Ok(None),
            Err(error) => Err(storage(error)),
        }
    }
}
