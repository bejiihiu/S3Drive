//! Plain records of the control plane and their strict wire forms: the
//! transaction record and the journal record.
//!
//! Every record here is written as compact JSON with a fixed field order,
//! refused with `deny_unknown_fields` and a small byte cap, and validated
//! after parsing. A record of a future format is refused by its `format`
//! number (probed before the strict parse), never negotiated.

use s3drive_core::encoding::{base64_decode, base64_encode};
use s3drive_manifest::FileRef;
use serde::{Deserialize, Serialize};

use crate::errors::{ControlError, preview};
use crate::validate::{
    check_format, corrupt, is_lower_hex64, parse_file_ref, probe_format, validate_id, validate_mac,
    validate_text,
};
use crate::{MAX_JOURNAL_PAYLOAD_BYTES, MAX_JOURNAL_RECORD_BYTES, MAX_TXN_BYTES};

/// Transaction record format version written and read by this build.
pub const TXN_FORMAT_VERSION: u32 = 1;

/// Journal record format version (the wire carries no explicit number; the
/// constant documents the contract and is reserved in the crate docs).
pub const JOURNAL_RECORD_FORMAT_VERSION: u32 = 1;

/// What a transaction is committing. Spellings match the catalog vocabulary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TxnKind {
    /// A whole-file put.
    Put,
    /// A streaming multipart upload.
    Multipart,
    /// A delete tombstone.
    Delete,
    /// A reference clone of another file's current generation.
    Copy,
}

/// Transaction FSM state, same spellings as `chunk_transactions.state`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TxnState {
    /// Row written, condition checked.
    Prepare,
    /// Chunking, hashing, planning pieces.
    Generate,
    /// Pieces going to members.
    Upload,
    /// Heads checked, chunks marked ready.
    Verify,
    /// Manifest put, head published.
    Commit,
    /// Local rows committed, control record settled.
    Complete,
    /// Rolled back or lost a conflict.
    Aborted,
}

impl TxnState {
    /// True for the two states a transaction never leaves.
    #[must_use]
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Complete | Self::Aborted)
    }
}

/// What one journal record is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum JournalKind {
    /// A file generation was committed.
    FileCommit,
    /// A file was deleted (tombstone head).
    FileDelete,
    /// A file snapshot was created.
    SnapshotCreated,
    /// A file snapshot was deleted.
    SnapshotDeleted,
}

impl JournalKind {
    /// The wire spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FileCommit => "file-commit",
            Self::FileDelete => "file-delete",
            Self::SnapshotCreated => "snapshot-created",
            Self::SnapshotDeleted => "snapshot-deleted",
        }
    }
}

/// One in-flight file commit as the control plane sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnRecord {
    /// Format version; this build reads [`TXN_FORMAT_VERSION`].
    pub format: u32,
    /// Transaction id; also names the object key.
    pub id: String,
    /// What kind of commit this is.
    pub kind: TxnKind,
    /// `blake3(file_key)` name of the file.
    pub file_ref: FileRef,
    /// The logical file path the transaction commits.
    pub file_key: String,
    /// Generation the commit expects to replace.
    pub base_generation: u64,
    /// Generation the commit creates; always `base_generation + 1`.
    pub new_generation: u64,
    /// Current FSM state.
    pub state: TxnState,
    /// Manifest SHA-256 (64 lowercase hex), once COMMIT filled it in.
    pub manifest_sha256: Option<String>,
    /// Logical file size being committed.
    pub size: u64,
    /// When the record last changed, milliseconds since the Unix epoch.
    pub updated_at_ms: i64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TxnWire {
    format: u32,
    id: String,
    kind: TxnKind,
    file_ref: String,
    file_key: String,
    base_generation: u64,
    new_generation: u64,
    state: TxnState,
    manifest_sha256: Option<String>,
    size: u64,
    updated_at_ms: i64,
}

impl TxnRecord {
    /// Check every invariant a transaction record must hold.
    ///
    /// # Errors
    ///
    /// [`ControlError::FormatTooNew`] / [`ControlError::Corrupt`] for a bad
    /// format, id, file key, generation pair or manifest digest.
    pub fn validate(&self) -> Result<(), ControlError> {
        check_format("transaction record", self.format, TXN_FORMAT_VERSION)?;
        validate_id("transaction id", &self.id)?;
        validate_text("file key", &self.file_key, 1024)?;
        if self.base_generation.checked_add(1) != Some(self.new_generation) {
            return Err(corrupt(
                "transaction record",
                format!(
                    "new_generation {} is not base_generation {} + 1",
                    self.new_generation, self.base_generation
                ),
            ));
        }
        if let Some(sha) = &self.manifest_sha256
            && !is_lower_hex64(sha)
        {
            return Err(corrupt(
                "transaction record",
                format!(
                    "manifest_sha256 is not 64 lowercase hex: {:?}",
                    preview(sha)
                ),
            ));
        }
        Ok(())
    }

    /// Validate, then encode as compact JSON with a fixed field order.
    ///
    /// # Errors
    ///
    /// Whatever [`TxnRecord::validate`] refuses.
    pub fn to_json(&self) -> Result<Vec<u8>, ControlError> {
        self.validate()?;
        let wire = TxnWire {
            format: self.format,
            id: self.id.clone(),
            kind: self.kind,
            file_ref: self.file_ref.as_str().to_owned(),
            file_key: self.file_key.clone(),
            base_generation: self.base_generation,
            new_generation: self.new_generation,
            state: self.state,
            manifest_sha256: self.manifest_sha256.clone(),
            size: self.size,
            updated_at_ms: self.updated_at_ms,
        };
        serde_json::to_vec(&wire)
            .map_err(|error| corrupt("transaction record", format!("cannot encode: {error}")))
    }

    /// Strict parse of a transaction record.
    ///
    /// # Errors
    ///
    /// [`ControlError::TooLarge`] over [`MAX_TXN_BYTES`],
    /// [`ControlError::FormatTooNew`] for a newer version,
    /// [`ControlError::Corrupt`] for anything off-shape (unknown, missing or
    /// duplicate fields, trailing data, wrong types, bad ids).
    pub fn from_json(bytes: &[u8]) -> Result<Self, ControlError> {
        if bytes.len() > MAX_TXN_BYTES {
            return Err(ControlError::TooLarge {
                what: "transaction record",
                bytes: bytes.len(),
                limit: MAX_TXN_BYTES,
            });
        }
        probe_format("transaction record", bytes, TXN_FORMAT_VERSION)?;
        let wire: TxnWire = serde_json::from_slice(bytes)
            .map_err(|error| corrupt("transaction record", format!("cannot parse: {error}")))?;
        let record = Self {
            format: wire.format,
            id: wire.id,
            kind: wire.kind,
            file_ref: parse_file_ref(&wire.file_ref)?,
            file_key: wire.file_key,
            base_generation: wire.base_generation,
            new_generation: wire.new_generation,
            state: wire.state,
            manifest_sha256: wire.manifest_sha256,
            size: wire.size,
            updated_at_ms: wire.updated_at_ms,
        };
        record.validate()?;
        Ok(record)
    }
}

/// One record of the chunk journal, verified as a chain member.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalRecord {
    /// Pool epoch the record was written under.
    pub epoch: String,
    /// Record sequence number; also names the object key.
    pub seq: u64,
    /// What the record is about.
    pub kind: JournalKind,
    /// Raw payload bytes the caller passed to
    /// [`crate::ChunkControlPlane::append_journal`].
    pub payload: Vec<u8>,
    /// Previous record's MAC (64 hex), empty for the first record of a chain.
    pub prev_mac: String,
    /// This record's MAC (64 hex).
    pub mac: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct JournalWire {
    epoch: String,
    seq: u64,
    kind: JournalKind,
    payload: String,
    prev_mac: String,
    mac: String,
}

/// What the journal MAC covers: the epoch, the kind and the payload
/// (base64, exactly as the wire spells it). Encoded as canonical JSON with a
/// fixed field order so writer and reader cannot disagree.
#[derive(Serialize)]
pub(crate) struct JournalSigned<'a> {
    pub(crate) epoch: &'a str,
    pub(crate) kind: JournalKind,
    pub(crate) payload: &'a str,
}

impl JournalRecord {
    /// Strict parse of a journal record from its wire JSON.
    ///
    /// # Errors
    ///
    /// [`ControlError::TooLarge`] over [`MAX_JOURNAL_RECORD_BYTES`],
    /// [`ControlError::Corrupt`] for a bad shape, bad base64 or bad MAC
    /// spelling. The MAC itself is checked by the control plane, which holds
    /// the key.
    pub fn from_json(bytes: &[u8]) -> Result<Self, ControlError> {
        if bytes.len() > MAX_JOURNAL_RECORD_BYTES {
            return Err(ControlError::TooLarge {
                what: "journal record",
                bytes: bytes.len(),
                limit: MAX_JOURNAL_RECORD_BYTES,
            });
        }
        let wire: JournalWire = serde_json::from_slice(bytes)
            .map_err(|error| corrupt("journal record", format!("cannot parse: {error}")))?;
        if wire.epoch.is_empty() {
            return Err(corrupt("journal record", "the record names no epoch"));
        }
        validate_mac("prev_mac", &wire.prev_mac, true)?;
        validate_mac("mac", &wire.mac, false)?;
        let payload = base64_decode(&wire.payload).map_err(|error| {
            corrupt("journal record", format!("payload is not base64: {error}"))
        })?;
        if payload.len() > MAX_JOURNAL_PAYLOAD_BYTES {
            return Err(ControlError::TooLarge {
                what: "journal payload",
                bytes: payload.len(),
                limit: MAX_JOURNAL_PAYLOAD_BYTES,
            });
        }
        Ok(Self {
            epoch: wire.epoch,
            seq: wire.seq,
            kind: wire.kind,
            payload,
            prev_mac: wire.prev_mac,
            mac: wire.mac,
        })
    }
}

/// The bytes the journal MAC covers: canonical JSON of `{epoch, kind, payload}`,
/// where `payload` is the base64 spelling of the raw bytes.
pub(crate) fn journal_signed(
    epoch: &str,
    kind: JournalKind,
    payload_base64: &str,
) -> Result<Vec<u8>, ControlError> {
    serde_json::to_vec(&JournalSigned {
        epoch,
        kind,
        payload: payload_base64,
    })
    .map_err(|error| {
        corrupt(
            "journal record",
            format!("cannot encode signed payload: {error}"),
        )
    })
}

/// Encode a signed journal record as compact JSON with a fixed field order.
pub(crate) fn encode_journal(record: &JournalRecord) -> Result<Vec<u8>, ControlError> {
    let wire = JournalWire {
        epoch: record.epoch.clone(),
        seq: record.seq,
        kind: record.kind,
        payload: base64_encode(&record.payload),
        prev_mac: record.prev_mac.clone(),
        mac: record.mac.clone(),
    };
    serde_json::to_vec(&wire)
        .map_err(|error| corrupt("journal record", format!("cannot encode: {error}")))
}
