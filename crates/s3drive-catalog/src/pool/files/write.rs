//! The two write paths over the file tables: [`commit_generation`] (head,
//! generation, refs, seq bump) and [`tombstone_file`] (state deleted, generation
//! bumped, refs kept). Both assume the caller's transaction is `IMMEDIATE`.

use rusqlite::{Transaction, params};

use super::read::{chunk_row_of, file_get, refs_of_generation};
use super::{
    CommitOutcome, FileTombstone, FilesError, GenerationCommit, TombstoneOutcome, file_revision,
};
use crate::federation::model::shown;
use crate::federation::{FederationError, Result as CatalogResult};
use crate::pool::model::{
    ChunkRefRow, FileRef, FileState, validate_file_key, validate_hex64, validate_key,
};
use std::collections::HashSet;

/// Record one committed generation in one transaction: the file head, the
/// generation row, every ref and the `pool_state.seq` bump.
///
/// On a fresh file (or a row still at generation 0) `base_generation` has to be
/// `0`; on an existing file it has to equal the stored generation, tombstone
/// included — a commit after a delete resurrects the file at the next
/// generation. The check and every write share the caller's transaction, so a
/// refusal writes nothing.
///
/// Repeating the exact commit (the row already holds `base + 1` with the same
/// manifest digest and the same refs) answers `Ok` with `replayed = true` and
/// writes nothing; any other generation mismatch is
/// [`FilesError::VersionConflict`].
///
/// # Errors
///
/// [`FilesError::VersionConflict`] / [`FilesError::FileRefMismatch`] before any
/// write, [`FilesError::ChunkNotFound`] / [`FilesError::InvalidRef`] for refs
/// that do not match their chunk rows, [`FilesError::InvalidFile`] for a zero
/// chunk size or an exhausted generation counter, and [`FilesError::Catalog`]
/// for the catalog's own refusals.
pub fn commit_generation(
    tx: &mut Transaction<'_>,
    commit: GenerationCommit,
) -> std::result::Result<CommitOutcome, FilesError> {
    validate_file_key(&commit.file_key)?;
    let expected_ref = FileRef::of_key(&commit.file_key);
    if commit.file_ref != expected_ref {
        return Err(FilesError::FileRefNotDerived {
            file_key: shown(&commit.file_key),
            given: commit.file_ref.to_string(),
            expected: expected_ref.to_string(),
        });
    }
    validate_key("manifest key", &commit.manifest_key)?;
    validate_hex64("manifest_sha256", &commit.manifest_sha256)?;
    if let Some(etag) = &commit.head_etag {
        validate_key("head etag", etag)?;
    }
    if commit.chunk_size == 0 {
        return Err(FilesError::InvalidFile {
            file_key: shown(&commit.file_key),
            reason: "chunk_size is zero",
        });
    }
    let now = fits(commit.now_ms, "now_ms")?;
    let size = fits(commit.size, "size")?;
    let chunk_size = fits(commit.chunk_size, "chunk_size")?;
    validate_refs(&commit)?;

    let existing = file_get(tx, &commit.file_key)?;
    if let Some(row) = &existing
        && row.file_ref != commit.file_ref
    {
        return Err(FilesError::FileRefMismatch {
            file_key: shown(&commit.file_key),
            stored: row.file_ref.to_string(),
            given: commit.file_ref.to_string(),
        });
    }
    let current_generation = existing.as_ref().map_or(0, |row| row.generation);
    if commit.base_generation != current_generation {
        if let Some(row) = &existing {
            let next = commit.base_generation.checked_add(1);
            if row.state == FileState::Live
                && next == Some(row.generation)
                && row.manifest_sha256.as_deref() == Some(commit.manifest_sha256.as_str())
            {
                let stored = refs_of_generation(tx, &commit.file_key, row.generation)?;
                let given = ref_rows(&commit, row.generation);
                if stored == given {
                    let seq = read_seq(tx)?;
                    let revision = file_revision(row.generation, &commit.manifest_sha256)?;
                    return Ok(CommitOutcome {
                        file_key: commit.file_key.clone(),
                        generation: row.generation,
                        previous_generation: commit.base_generation,
                        revision,
                        created: row.generation == 1,
                        resurrected: false,
                        replayed: true,
                        seq,
                        refs: stored.len(),
                    });
                }
            }
        }
        return Err(FilesError::VersionConflict {
            file_key: shown(&commit.file_key),
            expected: commit.base_generation,
            found: current_generation,
        });
    }

    // refs have to name chunks that are really there, and agree with their rows:
    // a ref that disagrees with `chunks` would make every later read guess which
    // of the two is the truth
    for reference in &commit.refs {
        let chunk = chunk_row_of(tx, &reference.chunk_id)?
            .ok_or_else(|| FilesError::ChunkNotFound(reference.chunk_id.clone()))?;
        if reference.size != chunk.size {
            return Err(FilesError::InvalidRef {
                file_key: shown(&commit.file_key),
                reason: format!(
                    "chunk {} is {} bytes in the catalog, the ref says {}",
                    reference.chunk_id, chunk.size, reference.size
                ),
            });
        }
        if reference.checksum != chunk.checksum {
            return Err(FilesError::InvalidRef {
                file_key: shown(&commit.file_key),
                reason: format!(
                    "chunk {} checksum disagrees with the chunks row",
                    reference.chunk_id
                ),
            });
        }
        if reference.encoding != chunk.encoding {
            return Err(FilesError::InvalidRef {
                file_key: shown(&commit.file_key),
                reason: format!(
                    "chunk {} encoding disagrees with the chunks row",
                    reference.chunk_id
                ),
            });
        }
    }

    let new_generation = commit
        .base_generation
        .checked_add(1)
        .ok_or(FilesError::InvalidFile {
            file_key: shown(&commit.file_key),
            reason: "the generation counter is at its ceiling",
        })?;
    let created = existing
        .as_ref()
        .is_none_or(|row| row.generation == 0 && row.state == FileState::Live);
    let resurrected = existing
        .as_ref()
        .is_some_and(|row| row.state == FileState::Deleted);
    let parent_generation = if commit.base_generation > 0 {
        Some(fits(commit.base_generation, "base_generation")?)
    } else {
        None
    };
    let chunk_count = fits(commit.refs.len() as u64, "ref count")?;
    let generation_i64 = fits(new_generation, "generation")?;

    tx.execute(
        "INSERT INTO chunk_files(file_key, file_ref, generation, size, chunk_size,
                manifest_sha256, head_etag, state, created_at_ms, modified_at_ms, deleted_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'live', ?8, ?8, NULL)
         ON CONFLICT(file_key) DO UPDATE SET
             generation = excluded.generation,
             size = excluded.size,
             chunk_size = excluded.chunk_size,
             manifest_sha256 = excluded.manifest_sha256,
             head_etag = excluded.head_etag,
             state = 'live',
             modified_at_ms = excluded.modified_at_ms,
             deleted_at_ms = NULL",
        params![
            commit.file_key,
            commit.file_ref.as_str(),
            generation_i64,
            size,
            chunk_size,
            commit.manifest_sha256,
            commit.head_etag,
            now,
        ],
    )?;
    tx.execute(
        "INSERT INTO chunk_generations(file_key, generation, manifest_key, manifest_sha256,
                size, chunk_size, chunk_count, parent_generation, created_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            commit.file_key,
            generation_i64,
            commit.manifest_key,
            commit.manifest_sha256,
            size,
            chunk_size,
            chunk_count,
            parent_generation,
            now,
        ],
    )?;
    let mut insert_ref = tx.prepare(
        "INSERT INTO chunk_refs(file_key, generation, chunk_index, chunk_id, size, checksum,
                encoding, blocks_digest)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
    )?;
    for reference in &commit.refs {
        insert_ref.execute(params![
            commit.file_key,
            generation_i64,
            fits(reference.chunk_index, "chunk_index")?,
            reference.chunk_id.as_str(),
            fits(reference.size, "size")?,
            reference.checksum.to_string(),
            reference.encoding.as_str(),
            reference.blocks_digest,
        ])?;
    }
    drop(insert_ref);
    let seq = bump_seq(tx, now)?;
    let revision = file_revision(new_generation, &commit.manifest_sha256)?;
    Ok(CommitOutcome {
        file_key: commit.file_key,
        generation: new_generation,
        previous_generation: commit.base_generation,
        revision,
        created,
        resurrected,
        replayed: false,
        seq,
        refs: commit.refs.len(),
    })
}

/// Tombstone a logical file: state `deleted`, generation bumped, revision kept
/// computable from the stored manifest digest.
///
/// The stored generations and refs stay where they are so snapshots keep
/// working and GC can see what stopped being reachable. The tombstone expects
/// the file at `base_generation`; repeating the same tombstone (the row already
/// deleted at `base + 1`) answers `Ok` with `replayed = true` and writes
/// nothing.
///
/// # Errors
///
/// [`FilesError::FileNotFound`] for a key nobody committed,
/// [`FilesError::VersionConflict`] for a moved generation,
/// [`FilesError::ConditionNotMet`] for a file that is already deleted, and
/// [`FilesError::Catalog`] for the catalog's own refusals.
pub fn tombstone_file(
    tx: &mut Transaction<'_>,
    tombstone: FileTombstone,
) -> std::result::Result<TombstoneOutcome, FilesError> {
    validate_file_key(&tombstone.file_key)?;
    if let Some(etag) = &tombstone.head_etag {
        validate_key("head etag", etag)?;
    }
    let now = fits(tombstone.now_ms, "now_ms")?;
    let Some(row) = file_get(tx, &tombstone.file_key)? else {
        return Err(FilesError::FileNotFound {
            file_key: shown(&tombstone.file_key),
        });
    };
    if row.state == FileState::Deleted {
        if tombstone.base_generation.checked_add(1) == Some(row.generation) {
            let seq = read_seq(tx)?;
            let revision = revision_of(row.generation, row.manifest_sha256.as_deref())?;
            return Ok(TombstoneOutcome {
                file_key: tombstone.file_key,
                generation: row.generation,
                previous_generation: tombstone.base_generation,
                revision,
                replayed: true,
                seq,
            });
        }
        if tombstone.base_generation == row.generation {
            return Err(FilesError::ConditionNotMet {
                file_key: shown(&tombstone.file_key),
                reason: "the file is already deleted",
            });
        }
        return Err(FilesError::VersionConflict {
            file_key: shown(&tombstone.file_key),
            expected: tombstone.base_generation,
            found: row.generation,
        });
    }
    if row.generation != tombstone.base_generation {
        return Err(FilesError::VersionConflict {
            file_key: shown(&tombstone.file_key),
            expected: tombstone.base_generation,
            found: row.generation,
        });
    }
    let new_generation =
        tombstone
            .base_generation
            .checked_add(1)
            .ok_or(FilesError::InvalidFile {
                file_key: shown(&tombstone.file_key),
                reason: "the generation counter is at its ceiling",
            })?;
    // manifest_sha256 stays on the row on purpose: the delete head still spells a
    // revision c<gen>-<sha16> from it, and the tombstone row remembers which
    // manifest was current when the file went away
    let changed = tx.execute(
        "UPDATE chunk_files
            SET state = 'deleted',
                generation = ?2,
                head_etag = ?3,
                modified_at_ms = ?4,
                deleted_at_ms = ?4
          WHERE file_key = ?1",
        params![
            tombstone.file_key,
            fits(new_generation, "generation")?,
            tombstone.head_etag,
            now,
        ],
    )?;
    if changed == 0 {
        return Err(FilesError::FileNotFound {
            file_key: shown(&tombstone.file_key),
        });
    }
    let seq = bump_seq(tx, now)?;
    let revision = revision_of(new_generation, row.manifest_sha256.as_deref())?;
    Ok(TombstoneOutcome {
        revision,
        file_key: tombstone.file_key,
        generation: new_generation,
        previous_generation: tombstone.base_generation,
        replayed: false,
        seq,
    })
}

// ---------------------------------------------------------------------------
// internals
// ---------------------------------------------------------------------------

/// The revision of a generation when its manifest digest is known.
fn revision_of(
    generation: u64,
    sha: Option<&str>,
) -> std::result::Result<Option<String>, FilesError> {
    sha.map(|sha| file_revision(generation, sha))
        .transpose()
        .map_err(FilesError::from)
}

/// Check the refs before a single row is written: dense indices starting at 0,
/// unique chunk ids, non-zero sizes and 64-hex digest anchors.
fn validate_refs(commit: &GenerationCommit) -> std::result::Result<(), FilesError> {
    let count = commit.refs.len() as u64;
    let mut seen_index = vec![false; commit.refs.len()];
    let mut seen_chunks = HashSet::new();
    for reference in &commit.refs {
        if reference.chunk_index >= count {
            return Err(FilesError::InvalidRef {
                file_key: shown(&commit.file_key),
                reason: format!(
                    "chunk_index {} is outside 0..{count}",
                    reference.chunk_index
                ),
            });
        }
        let slot = &mut seen_index[reference.chunk_index as usize];
        if *slot {
            return Err(FilesError::InvalidRef {
                file_key: shown(&commit.file_key),
                reason: format!("chunk_index {} appears twice", reference.chunk_index),
            });
        }
        *slot = true;
        if reference.size == 0 {
            return Err(FilesError::InvalidRef {
                file_key: shown(&commit.file_key),
                reason: format!("chunk {} has size zero", reference.chunk_id),
            });
        }
        if !seen_chunks.insert(reference.chunk_id.clone()) {
            return Err(FilesError::InvalidRef {
                file_key: shown(&commit.file_key),
                reason: format!("chunk {} is referenced more than once", reference.chunk_id),
            });
        }
        if validate_hex64("blocks_digest", &reference.blocks_digest).is_err() {
            return Err(FilesError::InvalidRef {
                file_key: shown(&commit.file_key),
                reason: format!(
                    "chunk {} has a blocks_digest that is not 64 lowercase hex",
                    reference.chunk_id
                ),
            });
        }
    }
    Ok(())
}

/// The refs of a commit in the shape `chunk_refs` hands them back, sorted by
/// index, so a replay can compare stored refs against what the caller sent.
fn ref_rows(commit: &GenerationCommit, generation: u64) -> Vec<ChunkRefRow> {
    let mut rows: Vec<ChunkRefRow> = commit
        .refs
        .iter()
        .map(|reference| ChunkRefRow {
            file_key: commit.file_key.clone(),
            generation,
            chunk_index: reference.chunk_index,
            chunk_id: reference.chunk_id.clone(),
            size: reference.size,
            checksum: reference.checksum.clone(),
            encoding: reference.encoding,
            blocks_digest: reference.blocks_digest.clone(),
        })
        .collect();
    rows.sort_by_key(|row| row.chunk_index);
    rows
}

/// Bump `pool_state.seq` for one file commit and stamp `updated_at_ms`; returns
/// the new watermark.
fn bump_seq(tx: &Transaction<'_>, now_ms: i64) -> CatalogResult<u64> {
    let changed = tx.execute(
        "UPDATE pool_state SET seq = seq + 1, updated_at_ms = ?1 WHERE id = 1",
        params![now_ms],
    )?;
    if changed == 0 {
        return Err(FederationError::CorruptRow {
            table: "pool_state",
            id: "1".to_owned(),
            reason: "the row is missing".to_owned(),
        });
    }
    read_seq(tx)
}

/// The stored control-journal watermark.
fn read_seq(conn: &rusqlite::Connection) -> CatalogResult<u64> {
    let stored: i64 = conn.query_row("SELECT seq FROM pool_state WHERE id = 1", [], |row| {
        row.get(0)
    })?;
    u64::try_from(stored).map_err(|_| FederationError::CorruptRow {
        table: "pool_state",
        id: "1".to_owned(),
        reason: format!("seq does not fit u64: {stored}"),
    })
}

fn fits(value: u64, field: &'static str) -> std::result::Result<i64, FilesError> {
    i64::try_from(value).map_err(|_| FilesError::OutOfRange { field, value })
}
