//! The control area in one member's bucket: the off-machine copy of the journal
//! and the snapshots, used for recovery after the machine is gone.
//!
//! Records are written *after* the local commit and are best-effort by design, with
//! the count of records behind reported to the caller — the same honesty the
//! namespace mirror already has ("the freshest it can be is every change that
//! landed"). Every call takes a `CancellationToken` and an `Arc<dyn ObjectStore>`;
//! nothing here opens a connection or spawns a thread.
//!
//! The control prefix is pinned to the pool's control member and never follows
//! placement policy — two mounts of one pool must not disagree about where the
//! journal lives.
//!
//! ## the chain is keyed, and a break is loud
//!
//! Each record carries `mac = blake3::keyed_hash(key, prev_mac || seq || payload)`,
//! where `prev_mac` is the previous record's MAC as its 64 lowercase hex characters
//! (empty for the first record of a chain), `seq` is the record's own seq in
//! big-endian, and `payload` is the JSON of `{"epoch":..,"rows":[..]}`. The key comes
//! from the sealed credential blob; this file never stores it, and its `Debug` is
//! redacted so a log line cannot print it.
//!
//! A keyed MAC is what makes the bucket an *adversary* rather than a backup: an
//! editor without the key cannot add a "the move finished, delete the source"
//! record, and cannot re-sign a chain it cut. A record that does not verify is
//! [`ControlError::ChainBroken`] naming its seq — never a record quietly skipped,
//! because a skipped record is a journal with a hole in it.
//!
//! ## replays are gated, not trusted
//!
//! The one thing a record may authorise is deleting a source copy, and only when the
//! record itself carries the digest of what landed on the destination: a `move`
//! record that says `committed` without a checksum is refused at replay time
//! ([`ControlError::MoveWithoutDigest`]). Bytes that cannot be named cannot be
//! proven to exist, so they never justify removing the only copy that does.
//!
//! ## bounded listings
//!
//! Reading the journal is a listing plus one GET per record. A provider that hands
//! back the continuation token it was given — or a fresh one forever, with nothing
//! in it — is stopped by [`MAX_RECORD_PAGES`] and said out loud
//! ([`ControlError::ListingUnbounded`]) instead of being followed until the process
//! dies.

use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use s3drive_core::{ByteRange, ObjectKey, WriteCondition};
use s3drive_storage::objects::MAX_LIST_KEYS;
use s3drive_storage::{
    DeleteRequest, GetRangeRequest, ListRequest, ObjectStore, PutRequest, StorageError,
    ensure_not_cancelled,
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::error::FederationError;
use super::model::{JournalOp, JournalRow, JournalState, shown, validate_key};
use super::snapshot::{JournalWire, SnapshotDoc, SnapshotError, snapshot_read};

/// How many listing pages the control area will walk before it refuses.
///
/// One page is [`MAX_LIST_KEYS`] keys, so this is sixty-four thousand records: far
/// past any journal that is still worth replaying, and far short of "keep asking
/// until the disk fills". A provider that ignores `max_keys` never reaches it
/// either, because a repeated continuation token is refused after the second page.
pub const MAX_RECORD_PAGES: usize = 64;

/// The widest page a listing may answer with.
const RECORD_PAGE_KEYS: u32 = MAX_LIST_KEYS;

/// Everything the control area can refuse.
#[derive(Debug, thiserror::Error)]
pub enum ControlError {
    /// The catalog refused a key or a row this crate cannot spell.
    #[error(transparent)]
    Catalog(#[from] FederationError),
    /// The member's bucket refused: unreachable, full, or an object that moved.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// A snapshot this build cannot read.
    #[error(transparent)]
    Snapshot(#[from] SnapshotError),
    /// A key this crate could not build (a prefix that is not a legal key).
    #[error(transparent)]
    Core(#[from] s3drive_core::CoreError),
    /// The record, or the link to its predecessor, does not verify under the key.
    #[error(
        "control record {seq} does not verify: it or its predecessor was edited, removed or \
         reordered by something that does not hold the chain key"
    )]
    ChainBroken {
        /// The seq of the record that failed.
        seq: u64,
    },
    /// A record the listing named is not there any more.
    #[error("control record {seq} is listed but missing: the chain has a hole at {seq}")]
    RecordMissing {
        /// The seq that vanished.
        seq: u64,
    },
    /// Something else already wrote this seq, with a different MAC: two writers are
    /// forking one chain.
    #[error("control record {seq} already exists with different contents")]
    RecordExists {
        /// The seq that is taken.
        seq: u64,
    },
    /// A completed move with nothing to prove the destination holds the bytes.
    #[error(
        "record {seq} claims {key} was moved without the destination digest; a move that cannot \
         name its bytes never authorises deleting the source"
    )]
    MoveWithoutDigest {
        /// The record's seq.
        seq: u64,
        /// The object that was moved, escaped for a log line.
        key: String,
    },
    /// A record or a snapshot that belongs to another catalog.
    #[error("control record {seq} belongs to catalog {found:?}, not {expected:?}")]
    StaleEpoch {
        /// The record (or snapshot watermark) the refusal is about.
        seq: u64,
        /// The epoch this area belongs to.
        expected: String,
        /// The epoch the record carries.
        found: String,
    },
    /// A key under the control prefix that is not a record this build writes.
    #[error("{key} under the control prefix is not a control record")]
    UnexpectedKey {
        /// The key, escaped for a log line.
        key: String,
    },
    /// A listing that will not end.
    #[error("the control area needs more than {limit} listing page(s); refusing to keep asking")]
    ListingUnbounded {
        /// The bound that was hit.
        limit: usize,
    },
    /// A record that is JSON but not a record: a row past the record's own seq, an
    /// empty batch, a body that will not encode.
    #[error("the control area refused: {reason}")]
    Inconsistent {
        /// What does not add up.
        reason: String,
    },
}

/// Convenience alias for the fallible control-area operations.
pub type Result<T> = std::result::Result<T, ControlError>;

/// The key the records are chained with, taken from the sealed credential blob.
///
/// It lives here so a record cannot be written or read without it; the `Debug`
/// implementation prints nothing that could leave a log line, because a leaked chain
/// key is a bucket anyone can rewrite.
#[derive(PartialEq, Eq)]
pub struct MacKey([u8; 32]);

impl MacKey {
    /// The key, as the credential blob hands it over.
    #[must_use]
    pub const fn new(key: [u8; 32]) -> Self {
        Self(key)
    }

    /// Derive the chain key from the control member's own secret.
    ///
    /// The one piece of key material an operator keeps after a machine is gone is the
    /// provider key pair, so the chain is keyed from its secret: a party that can list
    /// and put in the bucket but does not hold the secret cannot add, drop, reorder or
    /// re-sign a record. This is the derivation the mount uses; `new` stays for a
    /// caller that already has 32 bytes.
    ///
    /// Rotating the control member's secret starts a new chain: records signed with the
    /// old one fail verification, and a restore says so instead of guessing. The
    /// snapshot watermark bounds what has to be replayed, which is the cost of the
    /// rotation, not a hole.
    #[must_use]
    pub fn derive(secret: &[u8]) -> Self {
        Self(blake3::derive_key("s3drive pool control chain v1", secret))
    }

    /// Keyed MAC over `parts`, lowercase hex.
    ///
    /// Feeds the pieces to one keyed blake3 hasher in order, so the result is
    /// `blake3::keyed_hash(key, concat(parts))`. This is the primitive every
    /// control object signs with; [`chain_mac`] is the record-chain recipe on
    /// top of it, and the chunk control plane adds its own domain-separated
    /// recipes without a second copy of the hasher.
    #[must_use]
    pub fn mac(&self, parts: &[&[u8]]) -> String {
        let mut hasher = blake3::Hasher::new_keyed(&self.0);
        for part in parts {
            hasher.update(part);
        }
        hasher.finalize().to_hex().to_string()
    }
}

impl fmt::Debug for MacKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("MacKey(<redacted>)")
    }
}

/// One record of the control journal: the journal rows of one commit, chained.
///
/// The struct is what a caller *hands in* and what a caller *gets back*: a record
/// built with [`ControlRecord::new`] leaves `epoch`, `prev_mac` and `mac` empty, and
/// [`ControlArea::write_record`] fills all three (an empty `prev_mac` means "find the
/// previous record yourself"). What comes back out of [`ControlArea::records_since`]
/// is verified: the MAC matches the chain and the rows are replayable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlRecord {
    /// The catalog epoch the rows were written under.
    pub epoch: String,
    /// The record's own seq: the highest journal seq it carries.
    pub seq: u64,
    /// The journal rows this record carries, oldest first.
    pub rows: Vec<JournalRow>,
    /// The previous record's MAC, hex; empty for the first record of a chain.
    pub prev_mac: String,
    /// This record's MAC, hex; empty until it is written.
    pub mac: String,
}

impl ControlRecord {
    /// A record carrying `rows` as seq `seq`, with the epoch, the link and the MAC
    /// left to [`ControlArea::write_record`].
    #[must_use]
    pub fn new(seq: u64, rows: Vec<JournalRow>) -> Self {
        Self {
            epoch: String::new(),
            seq,
            rows,
            prev_mac: String::new(),
            mac: String::new(),
        }
    }
}

/// What a restore reads from one control area: the newest snapshot, and the records
/// that continue it past its watermark.
///
/// The snapshot is the base a catalog file is rebuilt from; the records are the
/// operations that committed after it and were never folded into it. Both came out
/// of the same bucket and were verified together: every record's MAC and link, and
/// every record's epoch against the snapshot's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreReading {
    /// The snapshot document the restored file is built from.
    pub snapshot: SnapshotDoc,
    /// Control records past `snapshot.seq`, oldest first, verified.
    pub records: Vec<ControlRecord>,
}

/// The journal and the snapshots of one pool, in one member's bucket.
pub struct ControlArea {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    epoch: String,
    key: MacKey,
}

// hand-written because the store behind the `Arc` has no `Debug` and the key must
// not be printed anyway
impl fmt::Debug for ControlArea {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ControlArea")
            .field("prefix", &self.prefix)
            .field("epoch", &self.epoch)
            .finish_non_exhaustive()
    }
}

impl ControlArea {
    /// Pin a control area to `store` under `prefix` for the catalog `epoch`.
    ///
    /// `prefix` is the control root as the configuration spells it (`<pool
    /// prefix>/.s3drive` and the like); records land under `<prefix>/journal/`, the
    /// snapshot at `<prefix>/snapshot.json`. The epoch is the catalog's own: a
    /// record stamped with another one belongs to another pool and is refused rather
    /// than stored.
    ///
    /// # Errors
    ///
    /// [`ControlError::Catalog`] for a prefix this crate cannot spell (empty, a
    /// control character, over 1024 bytes), [`ControlError::Inconsistent`] for an
    /// empty epoch.
    pub fn new(
        store: Arc<dyn ObjectStore>,
        prefix: impl Into<String>,
        epoch: impl Into<String>,
        key: MacKey,
    ) -> Result<Self> {
        let prefix = prefix.into();
        validate_key("control prefix", &prefix)?;
        let epoch = epoch.into();
        if epoch.is_empty() {
            return Err(ControlError::Inconsistent {
                reason: "the control area needs the catalog's epoch".to_owned(),
            });
        }
        Ok(Self {
            store,
            prefix,
            epoch,
            key,
        })
    }

    /// Where the records live (`<prefix>/journal/`).
    #[must_use]
    pub fn journal_prefix(&self) -> String {
        format!("{}/journal/", self.prefix)
    }

    /// The key of one record. Zero-padded so a listing is in seq order.
    #[must_use]
    pub fn record_key(&self, seq: u64) -> String {
        format!("{}{seq:020}.json", self.journal_prefix())
    }

    /// Where the snapshot lives (`<prefix>/snapshot.json`).
    #[must_use]
    pub fn snapshot_key(&self) -> String {
        format!("{}/snapshot.json", self.prefix)
    }

    /// Write one record, chain it to its predecessor and sign it.
    ///
    /// An empty `record.prev_mac` means the area finds the previous record itself
    /// (one bounded listing). A caller that already holds the predecessor's MAC
    /// passes it and saves that listing. The write is `CreateNew`: a second writer
    /// at the same seq is a forked chain, not an overwrite. A retry of a write whose
    /// answer was lost finds its own bytes there and succeeds.
    ///
    /// # Errors
    ///
    /// [`ControlError::StaleEpoch`] for a record of another catalog,
    /// [`ControlError::Inconsistent`] for a row past the record's own seq,
    /// [`ControlError::MoveWithoutDigest`] for a move this area would refuse to
    /// replay, [`ControlError::RecordExists`] for a forked chain, and the storage
    /// failures of the member.
    pub async fn write_record(
        &self,
        seq: u64,
        record: &ControlRecord,
        cancel: CancellationToken,
    ) -> Result<()> {
        ensure_not_cancelled(&cancel)?;
        if !record.epoch.is_empty() && record.epoch != self.epoch {
            return Err(ControlError::StaleEpoch {
                seq,
                expected: self.epoch.clone(),
                found: record.epoch.clone(),
            });
        }
        for row in &record.rows {
            if row.seq > seq {
                return Err(ControlError::Inconsistent {
                    reason: format!("record {seq} carries journal row {}", row.seq),
                });
            }
            validate_key("object key", &row.object_key)?;
        }
        if record.rows.is_empty() {
            return Err(ControlError::Inconsistent {
                reason: format!("record {seq} carries no journal row"),
            });
        }
        // never store what a replay would refuse
        check_replayable(seq, &record.rows)?;

        let rows: Vec<JournalWire> = record.rows.iter().map(JournalWire::from).collect();
        let prev_mac = if record.prev_mac.is_empty() {
            self.mac_below(seq, cancel.clone()).await?
        } else {
            record.prev_mac.clone()
        };
        let payload = payload_of(&self.epoch, &rows)?;
        let mac = chain_mac(&self.key, &prev_mac, seq, &payload);
        let wire = RecordWire {
            epoch: self.epoch.clone(),
            seq,
            rows,
            prev_mac,
            mac: mac.clone(),
        };
        let body = serde_json::to_vec(&wire).map_err(|error| ControlError::Inconsistent {
            reason: format!("record {seq} could not be encoded: {error}"),
        })?;
        let mut request = PutRequest::new(ObjectKey::new(self.record_key(seq))?, Bytes::from(body));
        request.condition = WriteCondition::CreateNew;
        match self.store.put(request, cancel.clone()).await {
            Ok(_) => Ok(()),
            // the record is already there: either our own retry (same MAC) or a
            // second writer forking the chain
            Err(StorageError::PreconditionFailed) => match self.read_record(seq, &cancel).await {
                Ok(stored) if stored.mac == mac => Ok(()),
                _ => Err(ControlError::RecordExists { seq }),
            },
            Err(error) => Err(error.into()),
        }
    }

    /// Every record past `seq`, oldest first, verified.
    ///
    /// Each record's own MAC is checked and so is the link to the record before it.
    /// The first record of the answer is exempt from the link check — the record it
    /// points at may have been compacted away — but never from its own.
    ///
    /// # Errors
    ///
    /// [`ControlError::ChainBroken`], [`ControlError::RecordMissing`],
    /// [`ControlError::StaleEpoch`], [`ControlError::MoveWithoutDigest`],
    /// [`ControlError::UnexpectedKey`], [`ControlError::ListingUnbounded`], and the
    /// storage failures of the member.
    pub async fn records_since(
        &self,
        seq: u64,
        cancel: CancellationToken,
    ) -> Result<Vec<ControlRecord>> {
        let wanted: Vec<u64> = self
            .record_seqs(&cancel)
            .await?
            .into_iter()
            .filter(|found| *found > seq)
            .collect();
        let mut records: Vec<ControlRecord> = Vec::with_capacity(wanted.len());
        for record_seq in wanted {
            records.push(self.read_record(record_seq, &cancel).await?);
        }
        for pair in records.windows(2) {
            if pair[1].prev_mac != pair[0].mac {
                return Err(ControlError::ChainBroken { seq: pair[1].seq });
            }
        }
        Ok(records)
    }

    /// Store a snapshot document, replacing the previous one.
    ///
    /// The whole document is one `put`, because the store seam takes one body; the
    /// streamed form ([`super::snapshot::snapshot_write`]) is what a caller uses when
    /// it wants the bytes in bounded memory first. Last writer wins: a snapshot is a
    /// cache of the catalog, and the chain of records is what says which one is
    /// still current.
    ///
    /// # Errors
    ///
    /// [`ControlError::Snapshot`] for a document this build would not restore,
    /// [`ControlError::StaleEpoch`] for another catalog's snapshot, and the storage
    /// failures of the member.
    pub async fn write_snapshot(&self, doc: &SnapshotDoc, cancel: CancellationToken) -> Result<()> {
        ensure_not_cancelled(&cancel)?;
        let body = serde_json::to_vec(doc).map_err(|error| ControlError::Inconsistent {
            reason: format!("the snapshot could not be encoded: {error}"),
        })?;
        self.put_snapshot(Bytes::from(body), cancel).await
    }

    /// Store a snapshot the catalog wrote as bytes, without encoding it twice.
    ///
    /// The bytes are parsed and checked exactly like [`Self::write_snapshot`]'s
    /// document — a snapshot this build would not restore is never stored — so a caller
    /// that produced them with [`super::snapshot::snapshot_bytes`] (the mount's clean
    /// close, the snapshot threshold) pays one parse instead of an encode and a parse.
    ///
    /// # Errors
    ///
    /// as [`Self::write_snapshot`].
    pub async fn write_snapshot_body(
        &self,
        body: impl Into<Bytes>,
        cancel: CancellationToken,
    ) -> Result<()> {
        ensure_not_cancelled(&cancel)?;
        self.put_snapshot(body.into(), cancel).await
    }

    /// The one validation-then-put every snapshot write goes through.
    async fn put_snapshot(&self, body: Bytes, cancel: CancellationToken) -> Result<()> {
        let doc = snapshot_read(&body[..])?;
        doc.check_format()?;
        if doc.epoch != self.epoch {
            return Err(ControlError::StaleEpoch {
                seq: doc.seq,
                expected: self.epoch.clone(),
                found: doc.epoch.clone(),
            });
        }
        let request = PutRequest::new(ObjectKey::new(self.snapshot_key())?, body);
        self.store.put(request, cancel).await?;
        Ok(())
    }

    /// The snapshot the bucket holds, when it holds one.
    ///
    /// # Errors
    ///
    /// [`ControlError::Snapshot`] for a document this build cannot read or a newer
    /// format, and the storage failures of the member.
    pub async fn latest_snapshot(&self, cancel: CancellationToken) -> Result<Option<SnapshotDoc>> {
        ensure_not_cancelled(&cancel)?;
        let key = self.snapshot_key();
        let Some(body) = read_whole(&self.store, &key, &cancel).await? else {
            return Ok(None);
        };
        let doc = snapshot_read(&body[..])?;
        doc.check_format()?;
        Ok(Some(doc))
    }

    /// Read what a restore needs from a control area whose catalog epoch is not known
    /// yet: the newest snapshot and the records past its watermark.
    ///
    /// [`Self::new`] wants an epoch because a writer must know which catalog it writes
    /// for; a machine rebuilding a lost catalog learns the epoch from the snapshot
    /// itself. So the snapshot is read first and its epoch becomes the area's: a
    /// record from another catalog is [`ControlError::StaleEpoch`], and a record whose
    /// MAC or link fails is [`ControlError::ChainBroken`] naming its seq.
    ///
    /// `Ok(None)` means the bucket holds no snapshot. Records alone cannot rebuild a
    /// catalog — they carry journal rows, not objects — so there is nothing to restore
    /// from.
    ///
    /// Records at or below the snapshot's watermark are not read: the snapshot already
    /// carries their state, and the restore compares any row at or below the watermark
    /// that a newer record still names against it.
    ///
    /// # Errors
    ///
    /// as [`Self::records_since`] and [`Self::latest_snapshot`], plus
    /// [`ControlError::Inconsistent`] for a snapshot that names no epoch.
    pub async fn read_for_restore(
        store: Arc<dyn ObjectStore>,
        prefix: impl Into<String>,
        key: MacKey,
        cancel: CancellationToken,
    ) -> Result<Option<RestoreReading>> {
        ensure_not_cancelled(&cancel)?;
        let prefix = prefix.into();
        validate_key("control prefix", &prefix)?;
        let snapshot_key = format!("{prefix}/snapshot.json");
        let Some(body) = read_whole(&store, &snapshot_key, &cancel).await? else {
            return Ok(None);
        };
        let snapshot = snapshot_read(&body[..])?;
        snapshot.check_format()?;
        if snapshot.epoch.is_empty() {
            return Err(ControlError::Inconsistent {
                reason: "the snapshot names no catalog epoch".to_owned(),
            });
        }
        let area = Self::new(store, prefix, snapshot.epoch.clone(), key)?;
        let records = area.records_since(snapshot.seq, cancel).await?;
        Ok(Some(RestoreReading { snapshot, records }))
    }

    /// Delete every record below `seq`, and only those. Returns how many went.
    ///
    /// The watermark is the caller's: compaction below a snapshot's `seq` is safe
    /// because the snapshot now carries that state, and compacting at or above it
    /// would throw away the records recovery still has to replay. A record that
    /// disappeared between the listing and the delete is not an error — somebody
    /// else compacted it.
    ///
    /// # Errors
    ///
    /// [`ControlError::UnexpectedKey`], [`ControlError::ListingUnbounded`], and the
    /// storage failures of the member.
    pub async fn compact_before(&self, seq: u64, cancel: CancellationToken) -> Result<u32> {
        let prefix = self.journal_prefix();
        let mut removed = 0u32;
        for record_seq in self.record_seqs(&cancel).await? {
            if record_seq >= seq {
                continue;
            }
            ensure_not_cancelled(&cancel)?;
            let key = ObjectKey::new(format!("{prefix}{record_seq:020}.json"))?;
            match self
                .store
                .delete(DeleteRequest::new(key), cancel.clone())
                .await
            {
                Ok(()) => removed += 1,
                Err(StorageError::NotFound { .. }) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(removed)
    }

    // -----------------------------------------------------------------------
    // internals
    // -----------------------------------------------------------------------

    /// The MAC of the newest record below `seq`, or empty when there is none.
    async fn mac_below(&self, seq: u64, cancel: CancellationToken) -> Result<String> {
        let below = self
            .record_seqs(&cancel)
            .await?
            .into_iter()
            .rfind(|found| *found < seq);
        match below {
            Some(found) => Ok(self.read_record(found, &cancel).await?.mac),
            None => Ok(String::new()),
        }
    }

    /// Fetch and verify one record.
    async fn read_record(&self, seq: u64, cancel: &CancellationToken) -> Result<ControlRecord> {
        let key = self.record_key(seq);
        let Some(body) = self.read_object(&key, cancel).await? else {
            return Err(ControlError::RecordMissing { seq });
        };
        let wire: RecordWire =
            serde_json::from_slice(&body[..]).map_err(|error| ControlError::Inconsistent {
                reason: format!("record {seq} is not the JSON this build writes: {error}"),
            })?;
        if wire.seq != seq {
            // the key names one seq and the body another: somebody moved a body
            return Err(ControlError::ChainBroken { seq });
        }
        if wire.epoch != self.epoch {
            return Err(ControlError::StaleEpoch {
                seq,
                expected: self.epoch.clone(),
                found: wire.epoch,
            });
        }
        let payload = payload_of(&wire.epoch, &wire.rows)?;
        if chain_mac(&self.key, &wire.prev_mac, wire.seq, &payload) != wire.mac {
            return Err(ControlError::ChainBroken { seq });
        }
        let rows: Vec<JournalRow> = wire.rows.into_iter().map(JournalRow::from).collect();
        check_replayable(seq, &rows)?;
        Ok(ControlRecord {
            epoch: wire.epoch,
            seq: wire.seq,
            rows,
            prev_mac: wire.prev_mac,
            mac: wire.mac,
        })
    }

    /// Every record seq the prefix holds, ascending, page-bounded.
    async fn record_seqs(&self, cancel: &CancellationToken) -> Result<Vec<u64>> {
        let prefix = self.journal_prefix();
        let mut seqs: Vec<u64> = Vec::new();
        let mut token: Option<String> = None;
        let mut pages = 0usize;
        loop {
            ensure_not_cancelled(cancel)?;
            let mut request = ListRequest::new(prefix.clone());
            request.max_keys = RECORD_PAGE_KEYS;
            request.continuation_token = token.clone();
            let page = self.store.list_page(request, cancel.clone()).await?;
            pages += 1;
            if pages > MAX_RECORD_PAGES {
                return Err(ControlError::ListingUnbounded {
                    limit: MAX_RECORD_PAGES,
                });
            }
            for object in &page.entries {
                seqs.push(seq_of_key(object.key.as_str(), &prefix)?);
            }
            if !page.is_truncated {
                break;
            }
            let Some(next) = page.next_continuation_token else {
                break;
            };
            if token.as_deref() == Some(next.as_str()) {
                // a lister that hands back the token it was given would list the
                // same page until the process dies
                return Err(ControlError::ListingUnbounded { limit: pages });
            }
            token = Some(next);
        }
        seqs.sort_unstable();
        seqs.dedup();
        Ok(seqs)
    }

    /// One whole object, or `None` when it is not there.
    async fn read_object(&self, key: &str, cancel: &CancellationToken) -> Result<Option<Bytes>> {
        read_whole(&self.store, key, cancel).await
    }
}

/// One whole object of a member's bucket, or `None` when it is not there.
async fn read_whole(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    cancel: &CancellationToken,
) -> Result<Option<Bytes>> {
    let request = GetRangeRequest::new(ObjectKey::new(key)?, ByteRange::open_ended(0));
    match store.get_range(request, cancel.clone()).await {
        Ok(outcome) => Ok(Some(outcome.data)),
        Err(StorageError::NotFound { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// The MAC of one record: `blake3::keyed_hash(key, prev_mac || seq_be || payload)`,
/// fed to the hasher in those three pieces.
///
/// Public because the chunk control plane keeps the same recipe for its own
/// journal chain rather than spelling a second one.
#[must_use]
pub fn chain_mac(key: &MacKey, prev_mac: &str, seq: u64, payload: &[u8]) -> String {
    let mut hasher = blake3::Hasher::new_keyed(&key.0);
    hasher.update(prev_mac.as_bytes());
    hasher.update(&seq.to_be_bytes());
    hasher.update(payload);
    hasher.finalize().to_hex().to_string()
}

/// What the MAC covers, spelled once so writer and reader cannot disagree.
fn payload_of(epoch: &str, rows: &[JournalWire]) -> Result<Vec<u8>> {
    serde_json::to_vec(&MacPayload { epoch, rows }).map_err(|error| ControlError::Inconsistent {
        reason: format!("the record payload could not be encoded: {error}"),
    })
}

/// The rule from the threat model: a record may only authorise deleting a source if
/// it carries the digest of what landed on the destination.
fn check_replayable(seq: u64, rows: &[JournalRow]) -> Result<()> {
    for row in rows {
        let finished_move = row.op == JournalOp::Move
            && row.state == JournalState::Committed
            && row.checksum.is_none();
        if finished_move {
            return Err(ControlError::MoveWithoutDigest {
                seq,
                key: shown(&row.object_key),
            });
        }
    }
    Ok(())
}

/// The seq a record key names, or a refusal for a key this build did not write.
fn seq_of_key(key: &str, prefix: &str) -> Result<u64> {
    let refused = || ControlError::UnexpectedKey { key: shown(key) };
    let digits = key
        .strip_prefix(prefix)
        .and_then(|rest| rest.strip_suffix(".json"))
        .filter(|digits| digits.len() == 20 && digits.bytes().all(|byte| byte.is_ascii_digit()))
        .ok_or_else(refused)?;
    digits.parse().map_err(|_| refused())
}

#[derive(Serialize)]
struct MacPayload<'a> {
    epoch: &'a str,
    rows: &'a [JournalWire],
}

#[derive(Serialize, Deserialize)]
struct RecordWire {
    epoch: String,
    seq: u64,
    rows: Vec<JournalWire>,
    prev_mac: String,
    mac: String,
}
