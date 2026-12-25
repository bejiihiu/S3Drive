//! Restoration: rebuild a managed index from the catalog in the bucket.
//!
//! A managed tree exists where the index says it does, and the catalog is the
//! copy that survives the index: one record per entry, plus a snapshot of the
//! whole tree. Restoration reads them back into an empty index and keeps the
//! entry ids, because the data objects are keyed by id
//! (`.s3drive/data/<id>`) — a restore that minted fresh ids would produce a
//! tree of names pointing at objects nobody can read.
//!
//! ## what "disagree" means
//!
//! The snapshot and the per-entry records are two spellings of one tree. When
//! both are present they have to name the same set of ids, for the same
//! service prefix, at a version this build understands. A gap between them is
//! [`CatalogError::Inconsistent`] rather than a best guess: a half-catalog
//! restored silently is a tree that looks complete and is not.
//!
//! ## order
//!
//! Entries are inserted parents first (by depth), through
//! [`NamespaceStore::restore_entry`], which checks the same bindings a create
//! does. Nothing here talks to the data objects.

use std::collections::{BTreeMap, BTreeSet};

use s3drive_core::{ByteRange, ObjectKey};
use s3drive_metadata::NamespaceStore;
use s3drive_namespace::{EntryId, EntryKind, ManagedConfig, NamespaceMode};
use s3drive_storage::objects::MAX_LIST_KEYS;
use s3drive_storage::{GetRangeRequest, ListRequest, ObjectStore};
use tokio_util::sync::CancellationToken;

use crate::entry::{CatalogEntry, CatalogSnapshot, SNAPSHOT_FORMAT_VERSION};
use crate::error::{CatalogError, Result};

/// Where the records came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RestoreSource {
    /// The whole-tree snapshot (one request), checked against the per-entry
    /// records.
    Snapshot,
    /// The per-entry records, one request each (no snapshot in the bucket).
    Entries,
}

/// What one restore did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestoreReport {
    /// Which source the tree came from.
    pub source: RestoreSource,
    /// Entries written into the index, root excluded.
    pub entries: usize,
    /// Files among them.
    pub files: usize,
    /// Directories among them.
    pub dirs: usize,
}

/// Rebuild `index` from the catalog in `store`.
///
/// # Errors
///
/// [`CatalogError::NotManaged`] for a native mount,
/// [`CatalogError::IndexNotEmpty`] when the index is not empty,
/// [`CatalogError::Inconsistent`] when the snapshot and the records disagree,
/// and storage/metadata failures.
pub async fn restore(
    index: &mut dyn NamespaceStore,
    store: &dyn ObjectStore,
    mode: &NamespaceMode,
    cancel: CancellationToken,
) -> Result<RestoreReport> {
    let NamespaceMode::Managed(config) = mode else {
        return Err(CatalogError::NotManaged);
    };
    let entries = index.entry_count()?;
    if entries > 1 {
        return Err(CatalogError::IndexNotEmpty { entries });
    }

    let recorded = list_recorded_ids(store, config, cancel.clone()).await?;
    let (source, catalog) = match read_snapshot(store, config, cancel.clone()).await? {
        Some(snapshot) => {
            check_snapshot(&snapshot, config, &recorded)?;
            (RestoreSource::Snapshot, snapshot.entries)
        }
        None => {
            let mut catalog = Vec::with_capacity(recorded.len());
            for id in &recorded {
                catalog.push(read_record(store, config, *id, cancel.clone()).await?);
            }
            (RestoreSource::Entries, catalog)
        }
    };

    let report = import(index, mode, catalog)?;
    Ok(RestoreReport { source, ..report })
}

/// Insert the catalog's entries parents first.
fn import(
    index: &mut dyn NamespaceStore,
    mode: &NamespaceMode,
    catalog: Vec<CatalogEntry>,
) -> Result<RestoreReport> {
    let root = index.root_id();
    let mut by_id: BTreeMap<EntryId, CatalogEntry> = BTreeMap::new();
    let mut files = 0usize;
    for entry in catalog {
        if entry.id.is_root() {
            // the root exists from index construction; a snapshot that lists
            // it is simply ignored here
            continue;
        }
        if entry.kind == EntryKind::File {
            files += 1;
        }
        // every id is inserted once: a catalog that lists one node twice is
        // not a tree, and guessing which record wins would be a silent merge
        if let Some(previous) = by_id.insert(entry.id, entry) {
            return Err(CatalogError::Inconsistent {
                reason: format!("entry {} appears more than once", previous.id),
            });
        }
    }

    // everything the inserts could refuse for a reason that does not need the
    // index is checked first: a restore that fails halfway leaves a tree the
    // next attempt refuses to touch
    check_names(&by_id, mode)?;

    let mut depth: BTreeMap<EntryId, usize> = BTreeMap::new();
    depth.insert(root, 0);
    for id in by_id.keys() {
        entry_depth(*id, &by_id, &mut depth, root)?;
    }

    let mut order: Vec<(usize, EntryId)> = depth
        .iter()
        .filter(|(id, _)| **id != root)
        .map(|(id, level)| (*level, *id))
        .collect();
    order.sort_unstable();

    let mut written = 0usize;
    for (_, id) in order {
        let Some(entry) = by_id.remove(&id) else {
            continue;
        };
        let record = entry.into_record(String::new());
        index.restore_entry(record)?;
        written += 1;
    }

    Ok(RestoreReport {
        source: RestoreSource::Entries,
        entries: written,
        files,
        dirs: written.saturating_sub(files),
    })
}

/// Every name the catalog would insert has to be a legal segment, and two
/// children of one parent cannot fold to the same name under the mount's case
/// policy — the index would refuse the second one anyway, and refusing here
/// means nothing was written.
fn check_names(catalog: &BTreeMap<EntryId, CatalogEntry>, mode: &NamespaceMode) -> Result<()> {
    let policy = mode.case_policy();
    let mut seen: BTreeSet<(EntryId, String)> = BTreeSet::new();
    for entry in catalog.values() {
        if let Err(error) = s3drive_namespace::validate_segment(&entry.name) {
            return Err(CatalogError::BadRecord {
                id: entry.id.to_string(),
                reason: error.to_string(),
            });
        }
        let Some(parent) = entry.parent_id else {
            continue;
        };
        if !seen.insert((parent, policy.comparison_key(&entry.name))) {
            return Err(CatalogError::Inconsistent {
                reason: format!(
                    "two entries under {parent} fold to the name {:?}",
                    entry.name
                ),
            });
        }
    }
    Ok(())
}

/// Depth of one entry, walking its ancestors. A cycle, a missing parent or a
/// chain longer than the catalog are all "this catalog cannot be a tree".
fn entry_depth(
    id: EntryId,
    catalog: &BTreeMap<EntryId, CatalogEntry>,
    depth: &mut BTreeMap<EntryId, usize>,
    root: EntryId,
) -> Result<usize> {
    let mut chain: Vec<EntryId> = Vec::new();
    let mut current = id;
    loop {
        if let Some(known) = depth.get(&current) {
            let mut level = *known;
            for link in chain.iter().rev() {
                level += 1;
                depth.insert(*link, level);
            }
            return Ok(level);
        }
        if current == root {
            depth.insert(root, 0);
            let mut level = 0;
            for link in chain.iter().rev() {
                level += 1;
                depth.insert(*link, level);
            }
            return Ok(level);
        }
        if chain.contains(&current) || chain.len() > catalog.len() {
            return Err(CatalogError::Inconsistent {
                reason: format!("entry {current} has a parent cycle"),
            });
        }
        chain.push(current);
        let Some(entry) = catalog.get(&current) else {
            return Err(CatalogError::Inconsistent {
                reason: format!("entry {current} is not in the catalog"),
            });
        };
        let Some(parent) = entry.parent_id else {
            return Err(CatalogError::Inconsistent {
                reason: format!("entry {current} has no parent and is not the root"),
            });
        };
        current = parent;
    }
}

/// Every id the per-entry records name under `…/catalog/entries/`.
async fn list_recorded_ids(
    store: &dyn ObjectStore,
    config: &ManagedConfig,
    cancel: CancellationToken,
) -> Result<BTreeSet<EntryId>> {
    let mut ids = BTreeSet::new();
    let mut token: Option<String> = None;
    loop {
        if cancel.is_cancelled() {
            return Err(CatalogError::Cancelled);
        }
        let mut request = ListRequest::new(config.catalog_entries_prefix());
        request.max_keys = MAX_LIST_KEYS;
        request.continuation_token = token.clone();
        let page = store.list_page(request, cancel.clone()).await?;
        for object in &page.entries {
            match config.entry_id_from_catalog_key(object.key.as_str()) {
                Ok(id) => {
                    ids.insert(id);
                }
                // a key under entries/ that is not a record is not ours to
                // interpret; say so instead of dropping a namespace node
                Err(error) => {
                    return Err(CatalogError::Inconsistent {
                        reason: format!("{} is not a catalog record: {error}", object.key.as_str()),
                    });
                }
            }
        }
        if !page.is_truncated {
            return Ok(ids);
        }
        token = page.next_continuation_token;
        if token.is_none() {
            return Ok(ids);
        }
    }
}

/// The snapshot, if the bucket has one.
async fn read_snapshot(
    store: &dyn ObjectStore,
    config: &ManagedConfig,
    cancel: CancellationToken,
) -> Result<Option<CatalogSnapshot>> {
    let Some(bytes) = read_object(store, &config.catalog_snapshot_key(), cancel).await? else {
        return Ok(None);
    };
    let snapshot: CatalogSnapshot =
        serde_json::from_slice(&bytes).map_err(|error| CatalogError::BadRecord {
            id: config.catalog_snapshot_key(),
            reason: error.to_string(),
        })?;
    Ok(Some(snapshot))
}

async fn read_record(
    store: &dyn ObjectStore,
    config: &ManagedConfig,
    id: EntryId,
    cancel: CancellationToken,
) -> Result<CatalogEntry> {
    let key = config.catalog_entry_key(id);
    let Some(bytes) = read_object(store, &key, cancel).await? else {
        return Err(CatalogError::Inconsistent {
            reason: format!("the listing named entry {id} but its record is gone"),
        });
    };
    serde_json::from_slice(&bytes).map_err(|error| CatalogError::BadRecord {
        id: key,
        reason: error.to_string(),
    })
}

async fn read_object(
    store: &dyn ObjectStore,
    key: &str,
    cancel: CancellationToken,
) -> Result<Option<bytes::Bytes>> {
    let request = GetRangeRequest::new(ObjectKey::new(key)?, ByteRange::open_ended(0));
    match store.get_range(request, cancel).await {
        Ok(outcome) => Ok(Some(outcome.data)),
        Err(s3drive_storage::StorageError::NotFound { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// The snapshot has to be this build's format, this mount's prefix, and the
/// same tree as the per-entry records.
fn check_snapshot(
    snapshot: &CatalogSnapshot,
    config: &ManagedConfig,
    recorded: &BTreeSet<EntryId>,
) -> Result<()> {
    if snapshot.version != SNAPSHOT_FORMAT_VERSION {
        return Err(CatalogError::Inconsistent {
            reason: format!(
                "the snapshot is format {} and this build reads {SNAPSHOT_FORMAT_VERSION}",
                snapshot.version
            ),
        });
    }
    if snapshot.service_prefix != config.service_prefix() {
        return Err(CatalogError::Inconsistent {
            reason: format!(
                "the snapshot was written under service prefix {:?} and this mount uses {:?}",
                snapshot.service_prefix,
                config.service_prefix()
            ),
        });
    }
    let mut seen: BTreeSet<EntryId> = BTreeSet::new();
    for entry in &snapshot.entries {
        if !seen.insert(entry.id) {
            return Err(CatalogError::Inconsistent {
                reason: format!("the snapshot lists entry {} twice", entry.id),
            });
        }
    }
    if &seen == recorded {
        return Ok(());
    }
    let missing = seen.difference(recorded).count();
    let extra = recorded.difference(&seen).count();
    Err(CatalogError::Inconsistent {
        reason: format!(
            "the snapshot names {missing} entry(ies) with no record and the records name {extra} \
             entry(ies) the snapshot does not; the catalog was written in two halves and cannot \
             be restored as one tree"
        ),
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use std::time::SystemTime;

    use super::*;
    use s3drive_namespace::Revision;

    fn entry(id: EntryId, parent: Option<EntryId>, name: &str, kind: EntryKind) -> CatalogEntry {
        let at = SystemTime::UNIX_EPOCH;
        CatalogEntry {
            version: crate::CATALOG_FORMAT_VERSION,
            id,
            parent_id: parent,
            name: name.to_owned(),
            kind,
            size: 0,
            revision: Revision::none(),
            created_at: at,
            accessed_at: at,
            modified_at: at,
            path: name.to_owned(),
        }
    }

    #[test]
    fn depth_counts_ancestors_and_refuses_cycles() {
        let root = EntryId::root();
        let a = EntryId::new();
        let b = EntryId::new();
        let mut catalog = BTreeMap::new();
        catalog.insert(a, entry(a, Some(root), "a", EntryKind::Directory));
        catalog.insert(b, entry(b, Some(a), "b", EntryKind::Directory));
        let mut depth = BTreeMap::new();
        depth.insert(root, 0);
        assert_eq!(entry_depth(b, &catalog, &mut depth, root).unwrap(), 2);
        assert_eq!(depth[&a], 1);

        // a parent cycle: b's parent is a, a's parent is b
        let mut cyclic = BTreeMap::new();
        cyclic.insert(a, entry(a, Some(b), "a", EntryKind::Directory));
        cyclic.insert(b, entry(b, Some(a), "b", EntryKind::Directory));
        let mut depth = BTreeMap::new();
        depth.insert(root, 0);
        let error = entry_depth(a, &cyclic, &mut depth, root).unwrap_err();
        assert!(
            matches!(error, CatalogError::Inconsistent { .. }),
            "{error:?}"
        );
    }

    #[test]
    fn a_snapshot_for_another_prefix_or_format_is_refused() {
        let config = ManagedConfig::default();
        let snapshot = CatalogSnapshot::new(".s3drive", Vec::new(), SystemTime::UNIX_EPOCH);
        assert!(check_snapshot(&snapshot, &config, &BTreeSet::new()).is_ok());

        let other = CatalogSnapshot::new("sys/other", Vec::new(), SystemTime::UNIX_EPOCH);
        assert!(check_snapshot(&other, &config, &BTreeSet::new()).is_err());

        let mut newer = snapshot.clone();
        newer.version = SNAPSHOT_FORMAT_VERSION + 1;
        assert!(check_snapshot(&newer, &config, &BTreeSet::new()).is_err());
    }

    #[test]
    fn duplicate_or_illegal_names_are_refused_before_anything_is_written() {
        let root = EntryId::root();
        let mode = NamespaceMode::Managed(ManagedConfig::default());
        let first = EntryId::new();
        let second = EntryId::new();
        let mut catalog = BTreeMap::new();
        catalog.insert(
            first,
            entry(first, Some(root), "docs", EntryKind::Directory),
        );
        catalog.insert(
            second,
            entry(second, Some(root), "DOCS", EntryKind::Directory),
        );
        let error = check_names(&catalog, &mode).unwrap_err();
        assert!(
            matches!(error, CatalogError::Inconsistent { .. }),
            "managed mode folds case, so these two cannot both exist: {error:?}"
        );

        let mut illegal = BTreeMap::new();
        illegal.insert(first, entry(first, Some(root), "CON.txt", EntryKind::File));
        let error = check_names(&illegal, &mode).unwrap_err();
        assert!(matches!(error, CatalogError::BadRecord { .. }), "{error:?}");
    }

    #[test]
    fn a_gap_between_snapshot_and_records_is_refused() {
        let config = ManagedConfig::default();
        let root = EntryId::root();
        let id = EntryId::new();
        let snapshot = CatalogSnapshot::new(
            ".s3drive",
            vec![entry(id, Some(root), "a", EntryKind::File)],
            SystemTime::UNIX_EPOCH,
        );
        assert!(check_snapshot(&snapshot, &config, &BTreeSet::from([id])).is_ok());
        let error = check_snapshot(&snapshot, &config, &BTreeSet::new()).unwrap_err();
        let message = error.to_string();
        assert!(message.contains("no record"), "{message}");
    }
}
