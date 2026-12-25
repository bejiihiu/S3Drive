//! `restore_entry`: the one write that keeps the id it is given.
//!
//! this is what a catalog restore lands through, so the two things it must
//! get right are the id (managed data objects are keyed by it) and the
//! bindings every other create checks (parent, name, uniqueness).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::{Duration, SystemTime};

use s3drive_metadata::{MetadataDb, MetadataError, NamespaceStore};
use s3drive_namespace::{
    EntryId, EntryKind, EntryRecord, EntryState, IndexError, ManagedConfig, NamespaceMode, Revision,
};

fn store() -> MetadataDb {
    MetadataDb::open_in_memory(
        NamespaceMode::Managed(ManagedConfig::default()),
        SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000),
    )
    .unwrap()
}

fn record(id: EntryId, parent: EntryId, name: &str, kind: EntryKind, size: u64) -> EntryRecord {
    let at = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_100);
    EntryRecord {
        id,
        parent_id: Some(parent),
        name: name.to_owned(),
        kind,
        size,
        created_at: at,
        accessed_at: at,
        modified_at: at,
        revision: Revision::new(Some("etag-1"), None),
        object_key: String::new(),
        state: EntryState::Active,
    }
}

#[test]
fn a_restored_entry_keeps_its_id_times_and_revision() {
    let mut db = store();
    let root = db.root_id();
    let dir_id = EntryId::new();
    let file_id = EntryId::new();

    let dir = db
        .restore_entry(record(dir_id, root, "docs", EntryKind::Directory, 0))
        .unwrap();
    assert_eq!(dir.id, dir_id);
    assert_eq!(
        dir.object_key,
        format!(".s3drive/directory-index/{dir_id}"),
        "the key is derived from the id the record kept"
    );
    let file = db
        .restore_entry(record(file_id, dir_id, "a.txt", EntryKind::File, 42))
        .unwrap();
    assert_eq!(file.id, file_id);
    assert_eq!(file.size, 42);
    assert_eq!(file.revision.etag.as_deref(), Some("etag-1"));
    assert_eq!(
        file.object_key,
        format!(".s3drive/data/{file_id}"),
        "data objects are named by entry id, which is why restore keeps it"
    );
    assert_eq!(
        db.path_of(file_id).unwrap().to_posix(),
        "docs/a.txt",
        "the tree resolves through the restored parent links"
    );
    assert_eq!(db.entry_count().unwrap(), 3, "root + dir + file");
}

/// a marking that outlived its journal row has nothing that could finish it,
/// so a restore brings the entry back usable instead of frozen.
#[test]
fn a_delete_pending_record_comes_back_active() {
    let mut db = store();
    let root = db.root_id();
    let mut pending = record(EntryId::new(), root, "gone.txt", EntryKind::File, 1);
    pending.state = EntryState::DeletePending;
    let restored = db.restore_entry(pending).unwrap();
    assert_eq!(restored.state, EntryState::Active);
}

#[test]
fn the_bindings_are_checked_like_any_create() {
    let mut db = store();
    let root = db.root_id();
    let dir = db
        .restore_entry(record(
            EntryId::new(),
            root,
            "docs",
            EntryKind::Directory,
            0,
        ))
        .unwrap();

    // an entry whose parent is not here yet
    let orphan = db.restore_entry(record(
        EntryId::new(),
        EntryId::new(),
        "b.txt",
        EntryKind::File,
        0,
    ));
    assert!(
        matches!(
            orphan,
            Err(MetadataError::Index(IndexError::ParentNotFound { .. }))
        ),
        "got {orphan:?}"
    );

    // the same id twice
    let again = db.restore_entry(record(dir.id, root, "other", EntryKind::Directory, 0));
    assert!(
        matches!(
            again,
            Err(MetadataError::Index(IndexError::InvalidState { .. }))
        ),
        "got {again:?}"
    );

    // the same name under the same parent, different case (managed is
    // case-insensitive)
    let collision = db.restore_entry(record(
        EntryId::new(),
        root,
        "DOCS",
        EntryKind::Directory,
        0,
    ));
    assert!(
        matches!(
            collision,
            Err(MetadataError::Index(IndexError::CaseCollision { .. }))
        ),
        "got {collision:?}"
    );

    // the root itself is never restored: it is there from the start
    let root_again = db.restore_entry(record(root, root, "root", EntryKind::Directory, 0));
    assert!(
        matches!(
            root_again,
            Err(MetadataError::Index(IndexError::CannotModifyRoot { .. }))
        ),
        "got {root_again:?}"
    );
}
