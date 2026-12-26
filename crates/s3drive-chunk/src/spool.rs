//! The local spool of a seam multipart upload (design §5.3.4).
//!
//! One upload's bytes live under `<spool_root>/<sanitized upload id>/`:
//!
//! - `<part:05>.part` — received parts not yet folded into the stream;
//! - `tail-<generation:020>.bin` — the bytes of the folded prefix that did not fill a
//!   chunk yet (and, briefly, the bytes of a complete chunk waiting for its
//!   catalog record);
//! - `state-<generation:020>.json` — which parts are folded (`absorbed_parts`), how
//!   many chunks the catalog holds (`chunks_finalized`) and how long the tail
//!   is. Generation-numbered files are the commit record: a new generation is
//!   written as fresh files (tail first, state second) and only then are the
//!   old ones deleted, so a crash leaves either the old state or the new one,
//!   never a half-written one.
//!
//! The catalog is the authority for `chunks_finalized`. A chunk is recorded in
//! the catalog before its bytes leave the tail; if the process dies between
//! the two, [`Spool::reconcile`] sees the catalog ahead of the state and trims
//! the difference off the front of the tail. Absorbing a part only touches the
//! spool state, and the part file is deleted after the new state is committed;
//! a leftover file of an absorbed part is removed on the next reconcile.
//!
//! Every path is built from a closed upload-id parser (the directory name is
//! `chk1_<32 hex>`, no colon and no traversable component) and every file
//! operation goes through `s3drive_utils::safe_fs`, so a junction or symlink
//! planted under the spool is refused rather than followed.

use std::collections::HashSet;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use s3drive_utils::safe_fs::{self, SafeFsError};
use serde::{Deserialize, Serialize};

use crate::errors::ChunkError;

/// Wire version of the spool state file.
const STATE_VERSION: u32 = 1;

/// What the spool knows about an upload's folded bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SpoolState {
    /// Generation of the tail/state files this state was read from.
    pub(crate) generation: u64,
    /// Chunks the catalog already records for this upload.
    pub(crate) chunks_finalized: u64,
    /// How many leading parts (1..=absorbed_parts) are folded into the tail
    /// and the finalized chunks; their part files are gone.
    pub(crate) absorbed_parts: u32,
    /// Length of the tail file: the bytes after the finalized chunks.
    pub(crate) tail_len: u64,
}

impl SpoolState {
    fn zero() -> Self {
        Self {
            generation: 0,
            chunks_finalized: 0,
            absorbed_parts: 0,
            tail_len: 0,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StateWire {
    version: u32,
    upload_id: String,
    chunk_size: u64,
    generation: u64,
    chunks_finalized: u64,
    absorbed_parts: u32,
    tail_len: u64,
}

/// The spool root shared by every upload of one chunk store.
#[derive(Debug, Clone)]
pub(crate) struct Spool {
    root: PathBuf,
}

impl Spool {
    /// Spool over `root` (created lazily on the first upload).
    pub(crate) fn new(root: PathBuf) -> Self {
        Self { root }
    }

    /// The sanitized directory name of an upload id: `chk1_<32 hex>`.
    ///
    /// The parser is closed: the id must be the canonical `chk1:<uuid v7>`
    /// spelling `new_upload_id` mints (lowercase hex, hyphens at the fixed
    /// places, version nibble 7, RFC 4122 variant). Anything else is refused
    /// before a path is built.
    pub(crate) fn dir_name(upload_id: &str) -> Result<String, ChunkError> {
        let Some(raw) = upload_id.strip_prefix("chk1:") else {
            return Err(invalid_upload_id());
        };
        if raw.len() != 36 {
            return Err(invalid_upload_id());
        }
        let mut hex = String::with_capacity(32);
        for (index, ch) in raw.chars().enumerate() {
            match index {
                8 | 13 | 18 | 23 => {
                    if ch != '-' {
                        return Err(invalid_upload_id());
                    }
                }
                _ => {
                    if !ch.is_ascii_hexdigit() || ch.is_ascii_uppercase() {
                        return Err(invalid_upload_id());
                    }
                    hex.push(ch);
                }
            }
        }
        if raw.as_bytes().get(14) != Some(&b'7') {
            return Err(invalid_upload_id());
        }
        if !matches!(raw.as_bytes().get(19), Some(b'8' | b'9' | b'a' | b'b')) {
            return Err(invalid_upload_id());
        }
        Ok(format!("chk1_{hex}"))
    }

    /// The directory one upload's parts live in.
    pub(crate) fn upload_dir(&self, upload_id: &str) -> Result<PathBuf, ChunkError> {
        Ok(self.root.join(Self::dir_name(upload_id)?))
    }

    /// Create the upload directory if it is missing (reparse-safe).
    pub(crate) fn create_upload_dir(&self, upload_id: &str) -> Result<PathBuf, ChunkError> {
        let dir = self.upload_dir(upload_id)?;
        safe_fs::create_dir_all(&dir).map_err(spool_failed)?;
        Ok(dir)
    }

    fn part_path(dir: &Path, part_number: u32) -> PathBuf {
        dir.join(format!("{part_number:05}.part"))
    }

    fn state_name(generation: u64) -> String {
        format!("state-{generation:020}.json")
    }

    fn tail_name(generation: u64) -> String {
        format!("tail-{generation:020}.bin")
    }

    /// Write one received part atomically (temporary sibling, sync, rename).
    pub(crate) fn write_part(
        &self,
        upload_id: &str,
        part_number: u32,
        data: &[u8],
    ) -> Result<(), ChunkError> {
        let dir = self.create_upload_dir(upload_id)?;
        let path = Self::part_path(&dir, part_number);
        safe_fs::write_atomic(&path, data).map_err(spool_failed)
    }

    /// Remove a part file; a missing file is fine.
    pub(crate) fn remove_part(&self, upload_id: &str, part_number: u32) -> Result<(), ChunkError> {
        let dir = self.upload_dir(upload_id)?;
        let path = Self::part_path(&dir, part_number);
        match safe_fs::remove_file(&path) {
            Ok(_) => Ok(()),
            Err(error) => Err(spool_failed(error)),
        }
    }

    /// Read the committed state of an upload. A missing directory or state
    /// means "nothing folded yet".
    fn read_state(&self, upload_id: &str, chunk_size: u64) -> Result<SpoolState, ChunkError> {
        let dir = self.upload_dir(upload_id)?;
        if !dir.exists() {
            return Ok(SpoolState::zero());
        }
        safe_fs::ensure_no_reparse(&dir).map_err(spool_failed)?;
        let mut best: Option<(u64, PathBuf)> = None;
        let entries = fs::read_dir(&dir).map_err(|error| {
            spool_failed(SafeFsError::Io {
                action: "could not list",
                path: dir.clone(),
                source: error,
            })
        })?;
        for entry in entries {
            let entry = entry.map_err(|error| {
                spool_failed(SafeFsError::Io {
                    action: "could not list",
                    path: dir.clone(),
                    source: error,
                })
            })?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            let Some(generation) = parse_state_gen(name) else {
                continue;
            };
            if best
                .as_ref()
                .is_none_or(|(current, _)| generation > *current)
            {
                best = Some((generation, entry.path()));
            }
        }
        let Some((generation, path)) = best else {
            return Ok(SpoolState::zero());
        };
        let bytes = safe_fs::read(&path).map_err(spool_failed)?;
        let wire: StateWire = serde_json::from_slice(&bytes).map_err(|error| {
            ChunkError::Operation(format!(
                "chunk spool state {} cannot be parsed: {error}",
                path.display()
            ))
        })?;
        if wire.version != STATE_VERSION {
            return Err(ChunkError::Operation(format!(
                "chunk spool state {} has version {}, not {STATE_VERSION}",
                path.display(),
                wire.version
            )));
        }
        if wire.upload_id != upload_id {
            return Err(ChunkError::Operation(format!(
                "chunk spool state {} belongs to another upload",
                path.display()
            )));
        }
        if wire.chunk_size != chunk_size {
            return Err(ChunkError::Operation(format!(
                "chunk spool state {} was written for chunk_size {}, the upload cuts at {chunk_size}",
                path.display(),
                wire.chunk_size
            )));
        }
        if wire.generation != generation {
            return Err(ChunkError::Operation(format!(
                "chunk spool state {} names generation {}",
                path.display(),
                wire.generation
            )));
        }
        let state = SpoolState {
            generation: wire.generation,
            chunks_finalized: wire.chunks_finalized,
            absorbed_parts: wire.absorbed_parts,
            tail_len: wire.tail_len,
        };
        let tail_path = dir.join(Self::tail_name(generation));
        let metadata = fs::symlink_metadata(&tail_path).map_err(|error| {
            spool_failed(SafeFsError::Io {
                action: "could not inspect",
                path: tail_path.clone(),
                source: error,
            })
        })?;
        if !metadata.is_file() || metadata.len() != state.tail_len {
            return Err(ChunkError::Operation(format!(
                "chunk spool tail {} holds {} bytes, the state says {}",
                tail_path.display(),
                metadata.len(),
                state.tail_len
            )));
        }
        Ok(state)
    }

    /// Read the tail bytes the state describes.
    pub(crate) fn read_tail(
        &self,
        upload_id: &str,
        state: &SpoolState,
    ) -> Result<Vec<u8>, ChunkError> {
        let dir = self.upload_dir(upload_id)?;
        let path = dir.join(Self::tail_name(state.generation));
        let bytes = match safe_fs::read(&path) {
            Ok(bytes) => bytes,
            Err(SafeFsError::Io { source, .. })
                if source.kind() == ErrorKind::NotFound && state.tail_len == 0 =>
            {
                // the zero state has no tail file yet
                return Ok(Vec::new());
            }
            Err(error) => return Err(spool_failed(error)),
        };
        if bytes.len() as u64 != state.tail_len {
            return Err(ChunkError::Operation(format!(
                "chunk spool tail {} changed underneath the upload ({} bytes, expected {})",
                path.display(),
                bytes.len(),
                state.tail_len
            )));
        }
        Ok(bytes)
    }

    /// Commit a new generation of tail + state, then drop the old generation
    /// files. The tail is written first, the state second: a crash between the
    /// two leaves the old committed state (and an orphan tail the next
    /// reconcile cleans up).
    fn commit_state(
        &self,
        upload_id: &str,
        chunk_size: u64,
        prev: &SpoolState,
        tail: &[u8],
        chunks_finalized: u64,
        absorbed_parts: u32,
    ) -> Result<SpoolState, ChunkError> {
        let dir = self.upload_dir(upload_id)?;
        let next_gen = prev
            .generation
            .checked_add(1)
            .ok_or_else(|| ChunkError::Operation("chunk spool generation overflowed".to_owned()))?;
        let tail_len = u64::try_from(tail.len()).map_err(|_| {
            ChunkError::Operation("chunk spool tail does not fit a byte count".to_owned())
        })?;
        let tail_path = dir.join(Self::tail_name(next_gen));
        safe_fs::write_atomic(&tail_path, tail).map_err(spool_failed)?;
        let wire = StateWire {
            version: STATE_VERSION,
            upload_id: upload_id.to_owned(),
            chunk_size,
            generation: next_gen,
            chunks_finalized,
            absorbed_parts,
            tail_len,
        };
        let json = serde_json::to_vec(&wire).map_err(|error| {
            ChunkError::Operation(format!("cannot encode chunk spool state: {error}"))
        })?;
        let state_path = dir.join(Self::state_name(next_gen));
        safe_fs::write_atomic(&state_path, &json).map_err(spool_failed)?;
        cleanup_generation_files(&dir, next_gen);
        Ok(SpoolState {
            generation: next_gen,
            chunks_finalized,
            absorbed_parts,
            tail_len,
        })
    }

    /// Bring the spool in line with the catalog and clean up leftovers:
    ///
    /// - a catalog ahead of the state means a crash happened after the chunk
    ///   record and before the tail update: the difference comes off the front
    ///   of the tail;
    /// - a state ahead of the catalog is corruption and is refused;
    /// - part files of absorbed parts and files of old/orphan generations are
    ///   removed.
    pub(crate) fn reconcile(
        &self,
        upload_id: &str,
        catalog_chunks: u64,
        chunk_size: u64,
    ) -> Result<SpoolState, ChunkError> {
        let dir = self.upload_dir(upload_id)?;
        if !dir.exists() {
            return Ok(SpoolState::zero());
        }
        let mut state = self.read_state(upload_id, chunk_size)?;
        if state.chunks_finalized > catalog_chunks {
            return Err(ChunkError::Operation(format!(
                "chunk spool state records {} finalized chunks, the catalog holds {catalog_chunks}",
                state.chunks_finalized
            )));
        }
        if state.chunks_finalized < catalog_chunks {
            let delta_chunks = catalog_chunks - state.chunks_finalized;
            let delta = delta_chunks.checked_mul(chunk_size).ok_or_else(|| {
                ChunkError::Operation("chunk spool tail offset overflowed".to_owned())
            })?;
            if delta > state.tail_len {
                return Err(ChunkError::Operation(format!(
                    "chunk spool tail holds {} bytes, the catalog is {delta_chunks} chunks ahead",
                    state.tail_len
                )));
            }
            let skip = usize::try_from(delta).map_err(|_| {
                ChunkError::Operation("chunk spool tail offset does not fit memory".to_owned())
            })?;
            let tail = self.read_tail(upload_id, &state)?;
            let new_tail = tail[skip..].to_vec();
            state = self.commit_state(
                upload_id,
                chunk_size,
                &state,
                &new_tail,
                catalog_chunks,
                state.absorbed_parts,
            )?;
        }
        cleanup_part_files(&dir, state.absorbed_parts);
        Ok(state)
    }

    /// Fold part `part_number` (which must be the next one after the absorbed
    /// prefix) into the tail and commit the new state. The part file is
    /// deleted afterwards; if that fails it is removed on the next reconcile.
    pub(crate) fn absorb_part(
        &self,
        upload_id: &str,
        state: &SpoolState,
        part_number: u32,
        expected_len: u64,
        chunk_size: u64,
    ) -> Result<SpoolState, ChunkError> {
        if state.absorbed_parts.checked_add(1) != Some(part_number) {
            return Err(ChunkError::Operation(format!(
                "chunk spool expected part {}, got part {part_number}",
                state.absorbed_parts.saturating_add(1)
            )));
        }
        let dir = self.upload_dir(upload_id)?;
        let path = Self::part_path(&dir, part_number);
        let part = safe_fs::read(&path).map_err(|error| match error {
            SafeFsError::Io { source, .. } if source.kind() == ErrorKind::NotFound => {
                ChunkError::Operation(format!(
                    "chunk spool file for part {part_number} is missing"
                ))
            }
            other => spool_failed(other),
        })?;
        if part.len() as u64 != expected_len {
            return Err(ChunkError::Operation(format!(
                "chunk spool file for part {part_number} holds {} bytes, the catalog says {expected_len}",
                part.len()
            )));
        }
        let mut tail = self.read_tail(upload_id, state)?;
        tail.extend_from_slice(&part);
        let new_state = self.commit_state(
            upload_id,
            chunk_size,
            state,
            &tail,
            state.chunks_finalized,
            part_number,
        )?;
        // the bytes are committed; a failed delete is repaired by the next reconcile
        let _ = safe_fs::remove_file(&path);
        Ok(new_state)
    }

    /// Commit that one full chunk was recorded in the catalog: the tail
    /// shrinks to `new_tail` and the chunk counter advances.
    pub(crate) fn commit_chunk(
        &self,
        upload_id: &str,
        state: &SpoolState,
        new_tail: &[u8],
        chunk_size: u64,
    ) -> Result<SpoolState, ChunkError> {
        let chunks = state.chunks_finalized.checked_add(1).ok_or_else(|| {
            ChunkError::Operation("chunk spool chunk counter overflowed".to_owned())
        })?;
        self.commit_state(
            upload_id,
            chunk_size,
            state,
            new_tail,
            chunks,
            state.absorbed_parts,
        )
    }

    /// Remove one upload's whole spool directory, one level only, refusing
    /// reparse points and unexpected directories. Missing is `Ok(false)`.
    pub(crate) fn remove_upload_dir(&self, upload_id: &str) -> Result<bool, ChunkError> {
        let dir = self.upload_dir(upload_id)?;
        if !dir.exists() {
            return Ok(false);
        }
        safe_fs::ensure_no_reparse(&dir).map_err(spool_failed)?;
        let entries = fs::read_dir(&dir).map_err(|error| {
            spool_failed(SafeFsError::Io {
                action: "could not list",
                path: dir.clone(),
                source: error,
            })
        })?;
        for entry in entries {
            let entry = entry.map_err(|error| {
                spool_failed(SafeFsError::Io {
                    action: "could not list",
                    path: dir.clone(),
                    source: error,
                })
            })?;
            let path = entry.path();
            safe_fs::remove_file(&path).map_err(spool_failed)?;
        }
        match fs::remove_dir(&dir) {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
            Err(source) => Err(spool_failed(SafeFsError::Io {
                action: "could not remove",
                path: dir,
                source,
            })),
        }
    }

    /// Remove spool directories that no live (open) upload owns: crash between
    /// the row delete and the directory cleanup, or a lost create. Only names
    /// that decode as our upload directories are touched.
    pub(crate) fn remove_orphan_dirs(
        &self,
        live_uploads: &HashSet<String>,
    ) -> Result<u32, ChunkError> {
        if !self.root.exists() {
            return Ok(0);
        }
        safe_fs::ensure_no_reparse(&self.root).map_err(spool_failed)?;
        let entries = fs::read_dir(&self.root).map_err(|error| {
            spool_failed(SafeFsError::Io {
                action: "could not list",
                path: self.root.clone(),
                source: error,
            })
        })?;
        let mut removed = 0_u32;
        for entry in entries {
            let Ok(entry) = entry else {
                continue;
            };
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            let Some(upload_id) = upload_id_from_dir_name(name) else {
                continue;
            };
            if live_uploads.contains(&upload_id) {
                continue;
            }
            let Ok(metadata) = fs::symlink_metadata(entry.path()) else {
                continue;
            };
            if !metadata.is_dir() {
                continue;
            }
            if self.remove_upload_dir(&upload_id).unwrap_or(false) {
                removed = removed.saturating_add(1);
            }
        }
        Ok(removed)
    }
}

/// Remove part files of absorbed parts (best effort; a leftover is harmless).
fn cleanup_part_files(dir: &Path, absorbed_parts: u32) {
    for part_number in 1..=absorbed_parts {
        let _ = safe_fs::remove_file(&Spool::part_path(dir, part_number));
    }
}

/// Remove every `state-*`/`tail-*` file that is not the committed generation.
fn cleanup_generation_files(dir: &Path, current_gen: u64) {
    let keep_state = Spool::state_name(current_gen);
    let keep_tail = Spool::tail_name(current_gen);
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name == keep_state || name == keep_tail {
            continue;
        }
        if name.starts_with("state-") || name.starts_with("tail-") {
            let _ = safe_fs::remove_file(&entry.path());
        }
    }
}

fn parse_state_gen(name: &str) -> Option<u64> {
    let rest = name.strip_prefix("state-")?;
    let rest = rest.strip_suffix(".json")?;
    if rest.len() != 20 || !rest.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    rest.parse::<u64>().ok()
}

fn upload_id_from_dir_name(name: &str) -> Option<String> {
    let hex = name.strip_prefix("chk1_")?;
    if hex.len() != 32 || !hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return None;
    }
    let raw = format!(
        "chk1:{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    );
    // round-trip through the closed parser: anything it refuses is not ours
    Spool::dir_name(&raw).ok().map(|_| raw)
}

fn invalid_upload_id() -> ChunkError {
    ChunkError::InvalidPolicy("upload id is not a chk1 uuid v7".to_owned())
}

fn spool_failed(error: SafeFsError) -> ChunkError {
    ChunkError::Operation(format!("chunk spool: {error}"))
}
