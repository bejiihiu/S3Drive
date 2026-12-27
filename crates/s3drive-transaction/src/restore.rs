//! Catalog restore from the control plane.
//!
//! The signed catalog snapshot envelope is verified by
//! [`ChunkControlPlane::read_for_restore`] (MAC, epoch, format, sha of the raw
//! body), the journal records above its watermark are read as one verified
//! chain starting exactly at `snapshot.seq + 1`, the body is parsed strictly
//! and replayed into a fresh catalog, the records are replayed onto it, and the
//! result is cross-checked against the control plane: every generation's
//! manifest is fetched and sha-verified, its refs and block-digest anchors match
//! the restored rows, every chunk a live generation or active snapshot names
//! has its pieces, each of those piece objects is HEADed on its member, and
//! the heads agree with the restored file rows.
//!
//! Nothing touches the target until the in-memory replay and every cross-check
//! pass. `dry_run` stops after the checks and reports the plan; `force` moves
//! an existing catalog to `<path>.bak` before the fresh file is renamed into
//! place. The fresh file is written to a sibling temp file first, so a crash
//! never leaves a half-restored `catalog.db`.
//!
//! ## What the body carries
//!
//! The body names `files`, `generations`, `refs`, `chunks`, `snapshots`,
//! `snapshot_refs`. The restorer also needs `pieces` (the cross-check is over
//! `chunk_pieces`) and `members` (their foreign key); both are optional on
//! parse (default empty) and are written by [`catalog_snapshot_body`].
//!
//! ## Piece objects on the members
//!
//! Every chunk a live generation or an active snapshot references must have
//! its piece objects in the members' buckets. Restore HEADs each such piece
//! through the member adapters in [`RestoreOptions::members`] and requires the
//! object to be there with the size the chunk's encoding implies (raw chunk
//! size, or the EC shard size), and the etag to match when the catalog recorded
//! one and the member reports one. A missing object or a mismatch is
//! [`TxnError::SnapshotDisagrees`]; an unreachable member is a storage refusal,
//! never a pass; a pinned piece whose member has no adapter is
//! [`TxnError::MemberAdaptersRequired`]. Chunks reachable only from older,
//! unpinned generations are not checked: GC may already have swept them.

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use s3drive_catalog::pool::{FileRef as CatalogFileRef, PoolCatalog, PoolMeta};
use s3drive_manifest::FileRef as ManifestFileRef;
use s3drive_storage::ObjectStore;
use tokio_util::sync::CancellationToken;

use crate::control::ChunkControlPlane;
use crate::errors::{ControlError, TxnError};
use crate::publish::{
    FileCommitPayload, FileDeletePayload, SnapshotCreatedPayload, SnapshotDeletedPayload,
    refs_from_manifest,
};
use crate::records::{JournalKind, JournalRecord};
use crate::snapshot_types::CatalogSnapshot;

mod replay;
mod verify;
mod wire;

/// Options for one catalog restore.
#[derive(Clone)]
pub struct RestoreOptions {
    /// Pool name the restored catalog is stamped with (must match the document
    /// the pool is opened with later).
    pub pool_name: String,
    /// When set, the snapshot must belong to this epoch; another epoch is
    /// [`ControlError::StaleEpoch`].
    pub expected_epoch: Option<String>,
    /// Validate and report only: nothing is written and no `.bak` is made.
    pub dry_run: bool,
    /// Replace an existing catalog, keeping it as `<path>.bak`.
    pub force: bool,
    /// Clock stamp for the fresh catalog row, ms since the Unix epoch.
    pub now_ms: u64,
    /// Member adapters by member id, prefix-applied (one prefix per member, as
    /// the fleet hands them out). Restore HEADs each pinned chunk's piece
    /// objects through these; a pinned piece whose member has no adapter is
    /// [`TxnError::MemberAdaptersRequired`].
    pub members: BTreeMap<String, Arc<dyn ObjectStore>>,
}

impl fmt::Debug for RestoreOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // the stores behind the Arcs have no Debug; the member ids are enough
        f.debug_struct("RestoreOptions")
            .field("pool_name", &self.pool_name)
            .field("expected_epoch", &self.expected_epoch)
            .field("dry_run", &self.dry_run)
            .field("force", &self.force)
            .field("now_ms", &self.now_ms)
            .field("members", &self.members.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl RestoreOptions {
    /// Options for restoring `pool_name` at `now_ms`, refusing an existing
    /// target and writing for real.
    #[must_use]
    pub fn new(pool_name: impl Into<String>, now_ms: u64) -> Self {
        Self {
            pool_name: pool_name.into(),
            expected_epoch: None,
            dry_run: false,
            force: false,
            now_ms,
            members: BTreeMap::new(),
        }
    }

    /// Require the snapshot to belong to `epoch`.
    #[must_use]
    pub fn with_expected_epoch(mut self, epoch: impl Into<String>) -> Self {
        self.expected_epoch = Some(epoch.into());
        self
    }

    /// Only validate; write nothing.
    #[must_use]
    pub fn dry_run(mut self) -> Self {
        self.dry_run = true;
        self
    }

    /// Replace an existing catalog and keep `<path>.bak`.
    #[must_use]
    pub fn force(mut self) -> Self {
        self.force = true;
        self
    }

    /// Register one member adapter used to HEAD piece objects during the
    /// restore cross-check. Pass the fleet's prefix-applied store for the
    /// member: the piece key is a pool key and the prefix is applied once.
    #[must_use]
    pub fn with_member(mut self, member: impl Into<String>, store: Arc<dyn ObjectStore>) -> Self {
        self.members.insert(member.into(), store);
        self
    }
}

/// What one restore validated and (unless dry-run) wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreReport {
    /// The catalog path the restore targeted.
    pub target: PathBuf,
    /// Watermark seq of the catalog snapshot used.
    pub snapshot_seq: u64,
    /// Epoch of the snapshot.
    pub snapshot_epoch: String,
    /// Lowercase hex SHA-256 of the snapshot body.
    pub snapshot_sha256: String,
    /// How many journal records above the watermark were replayed.
    pub journal_records: u64,
    /// Members inserted.
    pub members: u64,
    /// Chunks inserted.
    pub chunks: u64,
    /// File rows inserted.
    pub files: u64,
    /// Generation rows inserted (body + replayed commits).
    pub generations: u64,
    /// Ref rows inserted.
    pub refs: u64,
    /// Piece rows inserted.
    pub pieces: u64,
    /// File snapshot rows inserted.
    pub snapshots: u64,
    /// Snapshot ref rows inserted.
    pub snapshot_refs: u64,
    /// Was this a dry run (nothing written)?
    pub dry_run: bool,
    /// Was an existing catalog moved to `backup`?
    pub forced: bool,
    /// Where the old catalog went when `force` replaced it.
    pub backup: Option<PathBuf>,
}

/// Build the compact catalog snapshot body from a live catalog.
///
/// The caller signs and stores it with
/// [`ChunkControlPlane::write_catalog_snapshot`]. The bytes are validated as a
/// body before being returned, so a row this build cannot restore fails the
/// snapshot on the spot.
///
/// # Errors
///
/// A catalog read/validation refusal or a body that does not hold together.
pub fn catalog_snapshot_body(catalog: &PoolCatalog) -> Result<Vec<u8>, TxnError> {
    let pool_name = catalog.pool_state()?.name;
    let bytes = wire::build_body(catalog)?;
    let body = wire::parse_body(&bytes)?;
    wire::validate_body(&body)?;
    wire::validate_piece_provenance(&body, &pool_name)?;
    Ok(bytes)
}

/// Restore a fresh catalog at `target` from the control plane.
///
/// Unknown fields, a wrong epoch, a broken chain, a manifest that does not hash
/// to what the snapshot claims, a chunk without its pieces, a piece object the
/// member does not hold (or holds with the wrong size or etag) and a head ahead
/// of the snapshot are all refused before the target is touched.
///
/// # Errors
///
/// [`TxnError::TargetExists`] for an existing target without `force`,
/// [`TxnError::Control`] carrying [`ControlError::LegacySnapshotUnsupported`],
/// [`ControlError::StaleEpoch`], [`ControlError::ChainBroken`] or
/// [`ControlError::Corrupt`], [`TxnError::SnapshotDisagrees`],
/// [`TxnError::MemberAdaptersRequired`], a storage refusal for an unreachable
/// member, [`TxnError::UnsupportedJournalRecord`], and catalog/io failures.
pub async fn restore(
    target: &Path,
    plane: &ChunkControlPlane,
    opts: &RestoreOptions,
    cancel: CancellationToken,
) -> Result<RestoreReport, TxnError> {
    if cancel.is_cancelled() {
        return Err(ControlError::Cancelled.into());
    }
    if target.exists() && !opts.force {
        return Err(TxnError::TargetExists {
            path: target.display().to_string(),
        });
    }
    let reading = plane
        .read_for_restore(cancel.clone())
        .await?
        .ok_or(TxnError::NoCatalogSnapshot)?;
    let snapshot = &reading.snapshot;
    if let Some(expected) = opts.expected_epoch.as_deref()
        && expected != snapshot.epoch
    {
        return Err(ControlError::StaleEpoch {
            seq: snapshot.seq,
            expected: expected.to_owned(),
            found: snapshot.epoch.clone(),
        }
        .into());
    }
    let body = wire::parse_body(&snapshot.body)?;
    wire::validate_body(&body)?;
    wire::validate_piece_provenance(&body, &opts.pool_name)?;
    let prepared = prepare_records(snapshot, &reading.records, plane, &cancel).await?;

    // validate + replay + cross-check in memory before touching the target
    let (in_memory, mut counts) = build_in_memory(opts, snapshot, &body, &prepared)?;
    verify::verify_restored(&in_memory, plane, opts, &cancel).await?;
    drop(in_memory);
    counts.records = prepared.len() as u64;
    for record in &prepared {
        if let replay::PreparedRecord::Commit { refs, .. } = record {
            counts.generations = counts.generations.saturating_add(1);
            counts.refs = counts.refs.saturating_add(refs.len() as u64);
        }
    }

    let mut backup = None;
    let mut forced = false;
    if !opts.dry_run {
        if let Some(parent) = target.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let tmp = temp_path(target);
        let built = build_at(&tmp, opts, snapshot, &body, &prepared);
        if let Err(error) = built {
            let _ = std::fs::remove_file(&tmp);
            let _ = std::fs::remove_file(wal_path(&tmp));
            let _ = std::fs::remove_file(shm_path(&tmp));
            return Err(error);
        }
        if opts.force && target.exists() {
            let bak = backup_path(target);
            if bak.exists() {
                std::fs::remove_file(&bak)?;
            }
            std::fs::rename(target, &bak)?;
            backup = Some(bak.clone());
            forced = true;
            if let Err(error) = std::fs::rename(&tmp, target) {
                // put the old catalog back before reporting the failure
                let _ = std::fs::rename(&bak, target);
                let _ = std::fs::remove_file(&tmp);
                return Err(error.into());
            }
        } else {
            std::fs::rename(&tmp, target)?;
        }
    }

    Ok(RestoreReport {
        target: target.to_path_buf(),
        snapshot_seq: snapshot.seq,
        snapshot_epoch: snapshot.epoch.clone(),
        snapshot_sha256: snapshot.sha256.clone(),
        journal_records: counts.records,
        members: counts.members,
        chunks: counts.chunks,
        files: counts.files,
        generations: counts.generations,
        refs: counts.refs,
        pieces: counts.pieces,
        snapshots: counts.snapshots,
        snapshot_refs: counts.snapshot_refs,
        dry_run: opts.dry_run,
        forced,
        backup,
    })
}

/// The entry point without member adapters: restore `target` from `plane`, with
/// the pool name taken from the target's parent directory
/// (`<data>/pools/<pool>/`) and `force` off.
///
/// It cannot HEAD piece objects because it has no member adapters: a snapshot
/// that references chunks with pieces is refused with
/// [`TxnError::MemberAdaptersRequired`]. Callers that can supply adapters use
/// [`restore`] with [`RestoreOptions::with_member`]; a pool with no referenced
/// chunks (an empty or zero-byte-only snapshot) restores here unchanged.
///
/// # Errors
///
/// As [`restore`], plus [`TxnError::MemberAdaptersRequired`] when the snapshot
/// pins a chunk whose piece object would have to be checked.
pub async fn restore_catalog(
    target: &Path,
    plane: &ChunkControlPlane,
    expected_epoch: Option<&str>,
    dry_run: bool,
    cancel: CancellationToken,
) -> Result<RestoreReport, TxnError> {
    let pool_name = target
        .parent()
        .and_then(|parent| parent.file_name())
        .and_then(|name| name.to_str())
        .filter(|name| !name.is_empty())
        .unwrap_or("pool");
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duration| {
            u64::try_from(duration.as_millis()).unwrap_or(0)
        });
    let mut opts = RestoreOptions::new(pool_name, now_ms);
    if let Some(epoch) = expected_epoch {
        opts = opts.with_expected_epoch(epoch);
    }
    if dry_run {
        opts = opts.dry_run();
    }
    restore(target, plane, &opts, cancel).await
}

// ---------------------------------------------------------------------------
// record preparation
// ---------------------------------------------------------------------------

async fn prepare_records(
    snapshot: &CatalogSnapshot,
    records: &[JournalRecord],
    plane: &ChunkControlPlane,
    cancel: &CancellationToken,
) -> Result<Vec<replay::PreparedRecord>, TxnError> {
    let mut prepared = Vec::with_capacity(records.len());
    let mut expected_seq = snapshot.seq.checked_add(1).ok_or(ControlError::Corrupt {
        what: "journal".to_owned(),
        reason: "sequence number overflow".to_owned(),
    })?;
    for record in records {
        if record.seq != expected_seq {
            return Err(ControlError::ChainBroken { seq: record.seq }.into());
        }
        match record.kind {
            JournalKind::FileCommit => {
                let payload = FileCommitPayload::from_json(&record.payload)?;
                check_payload_ref(&payload.file_key, &payload.file_ref)?;
                let file_ref = ManifestFileRef::parse(&payload.file_ref)?;
                let expected_key = plane.manifest_key(&file_ref, payload.generation);
                if payload.manifest_key != expected_key {
                    return Err(TxnError::SnapshotDisagrees {
                        what: format!("journal record {}", record.seq),
                        detail: format!(
                            "manifest_key {:?} is not the derived key {expected_key:?}",
                            payload.manifest_key
                        ),
                    });
                }
                let manifest = match plane
                    .get_manifest(
                        &file_ref,
                        payload.generation,
                        &payload.manifest_sha256,
                        cancel.clone(),
                    )
                    .await
                {
                    Ok(manifest) => manifest,
                    Err(
                        error @ (ControlError::NotFound { .. }
                        | ControlError::Corrupt { .. }
                        | ControlError::Manifest(_)
                        | ControlError::TooLarge { .. }),
                    ) => {
                        return Err(TxnError::SnapshotDisagrees {
                            what: format!("journal record {}", record.seq),
                            detail: format!("manifest check failed: {error}"),
                        });
                    }
                    Err(error) => return Err(error.into()),
                };
                if manifest.size != payload.size
                    || manifest.chunk_size != payload.chunk_size
                    || manifest.parent_generation != payload.parent_generation
                {
                    return Err(TxnError::SnapshotDisagrees {
                        what: format!("journal record {}", record.seq),
                        detail: "the manifest disagrees with the commit payload".to_owned(),
                    });
                }
                let refs = refs_from_manifest(&manifest)?;
                prepared.push(replay::PreparedRecord::Commit {
                    seq: record.seq,
                    payload,
                    refs,
                });
            }
            JournalKind::FileDelete => {
                let payload = FileDeletePayload::from_json(&record.payload)?;
                check_payload_ref(&payload.file_key, &payload.file_ref)?;
                prepared.push(replay::PreparedRecord::Delete {
                    seq: record.seq,
                    payload,
                });
            }
            JournalKind::SnapshotCreated => {
                let payload = SnapshotCreatedPayload::from_json(&record.payload)?;
                for reference in &payload.refs {
                    check_payload_ref(
                        &reference.file_key,
                        ManifestFileRef::of_key(&reference.file_key).as_str(),
                    )?;
                }
                prepared.push(replay::PreparedRecord::SnapshotCreated {
                    seq: record.seq,
                    payload,
                });
            }
            JournalKind::SnapshotDeleted => {
                let payload = SnapshotDeletedPayload::from_json(&record.payload)?;
                prepared.push(replay::PreparedRecord::SnapshotDeleted {
                    seq: record.seq,
                    payload,
                });
            }
        }
        expected_seq = expected_seq.saturating_add(1);
    }
    Ok(prepared)
}

fn check_payload_ref(file_key: &str, file_ref: &str) -> Result<(), TxnError> {
    let derived = ManifestFileRef::of_key(file_key);
    if derived.as_str() != file_ref {
        return Err(TxnError::SnapshotDisagrees {
            what: "journal record".to_owned(),
            detail: format!("file_ref {file_ref} of {file_key} is not blake3(file_key)"),
        });
    }
    // parse through the catalog's id too so a bad shape is caught early
    let _ = CatalogFileRef::parse(file_ref)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// catalog building
// ---------------------------------------------------------------------------

fn build_in_memory(
    opts: &RestoreOptions,
    snapshot: &CatalogSnapshot,
    body: &wire::SnapshotBody,
    records: &[replay::PreparedRecord],
) -> Result<(PoolCatalog, replay::ReplayCounts), TxnError> {
    let mut catalog = PoolCatalog::open_in_memory(PoolMeta::new(&opts.pool_name), opts.now_ms)?;
    replay::stamp_state(&mut catalog, &snapshot.epoch, snapshot.seq, opts.now_ms)?;
    let mut counts = replay::apply_body(&mut catalog, body, opts.now_ms)?;
    counts.records = replay::apply_records(&mut catalog, records)?;
    check_final_seq(&catalog, snapshot.seq, records.len())?;
    Ok((catalog, counts))
}

fn build_at(
    path: &Path,
    opts: &RestoreOptions,
    snapshot: &CatalogSnapshot,
    body: &wire::SnapshotBody,
    records: &[replay::PreparedRecord],
) -> Result<(), TxnError> {
    let mut catalog = PoolCatalog::open(path, PoolMeta::new(&opts.pool_name), opts.now_ms)?;
    replay::stamp_state(&mut catalog, &snapshot.epoch, snapshot.seq, opts.now_ms)?;
    let _ = replay::apply_body(&mut catalog, body, opts.now_ms)?;
    let _ = replay::apply_records(&mut catalog, records)?;
    check_final_seq(&catalog, snapshot.seq, records.len())?;
    // make the WAL part of the main file before the temp is renamed into place
    let _ = catalog.read_with(|conn| -> Result<(), TxnError> {
        let _: (i64, i64, i64) = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?;
        Ok(())
    });
    drop(catalog);
    Ok(())
}

fn check_final_seq(
    catalog: &PoolCatalog,
    snapshot_seq: u64,
    records: usize,
) -> Result<(), TxnError> {
    let seq = catalog.seq()?;
    let expected = snapshot_seq.saturating_add(records as u64);
    if seq != expected {
        return Err(TxnError::SnapshotDisagrees {
            what: "pool_state.seq".to_owned(),
            detail: format!("restored seq is {seq}, expected {expected}"),
        });
    }
    Ok(())
}

fn backup_path(target: &Path) -> PathBuf {
    let mut name = target
        .file_name()
        .map(|name| name.to_os_string())
        .unwrap_or_default();
    name.push(".bak");
    target.with_file_name(name)
}

fn temp_path(target: &Path) -> PathBuf {
    let base = target
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("catalog.db");
    target.with_file_name(format!(".{base}.restore-{}.tmp", uuid::Uuid::now_v7()))
}

fn wal_path(path: &Path) -> PathBuf {
    let mut text = path.as_os_str().to_os_string();
    text.push("-wal");
    PathBuf::from(text)
}

fn shm_path(path: &Path) -> PathBuf {
    let mut text = path.as_os_str().to_os_string();
    text.push("-shm");
    PathBuf::from(text)
}
