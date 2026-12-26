//! `adopt_file`: an index entry bound to a key that already exists outside the
//! id namespace.
//!
//! a pool catalog knows its objects by key (`photos/a.jpg`), while a managed
//! mount names its own files by entry id (`.s3drive/data/<id>`). adoption is how
//! the index learns about an object the catalog already holds without moving a
//! byte; everything else about the managed namespace must stay exactly as it
//! was.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::{Duration, SystemTime};

use s3drive_metadata::{MetadataDb, MetadataError, NamespaceStore};
use s3drive_namespace::{
    EntryId, IndexError, MAX_KEY_BYTES, ManagedConfig, MappingError, NamespaceMode, NativeConfig,
    Revision,
};

fn store() -> MetadataDb {
    MetadataDb::open_in_memory(
        NamespaceMode::Managed(ManagedConfig::default()),
        SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000),
    )
    .unwrap()
}

fn at(secs: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(secs)
}

#[test]
fn an_adopted_entry_keeps_the_catalog_key_and_rename_stays_metadata_only() {
    let mut db = store();
    let root = db.root_id();
    let dir = db.create_dir(root, "photos", at(1_700_000_010)).unwrap();

    let adopted = db
        .adopt_file(
            dir.id,
            "a.jpg",
            42,
            Revision::new(Some("p3"), None),
            "photos/a.jpg",
            at(1_700_000_020),
        )
        .unwrap();
    assert_eq!(adopted.object_key, "photos/a.jpg");
    assert_eq!(adopted.size, 42);
    assert_eq!(adopted.revision.etag.as_deref(), Some("p3"));
    assert_eq!(db.resolve_path_str("photos/a.jpg").unwrap().id, adopted.id);

    // a file created through the mount still gets an id-shaped key: adoption
    // did not weaken the managed key rule
    let created = db
        .create_file(
            dir.id,
            "new.jpg",
            7,
            Revision::new(Some("p1"), None),
            at(1_700_000_030),
        )
        .unwrap();
    assert_eq!(created.object_key, format!(".s3drive/data/{}", created.id));

    // renaming either changes names only; the keys stay where the bytes are
    let renamed = db.rename(adopted.id, "b.jpg", at(1_700_000_040)).unwrap();
    assert_eq!(renamed.object_key, "photos/a.jpg");
    assert_eq!(db.path_of(adopted.id).unwrap().to_posix(), "photos/b.jpg");
    let moved = db
        .move_to(adopted.id, root, "b.jpg", at(1_700_000_050))
        .unwrap();
    assert_eq!(moved.object_key, "photos/a.jpg");
}

#[test]
fn an_adopted_entry_is_checked_like_any_create() {
    let mut db = store();
    let root = db.root_id();
    let first = db
        .adopt_file(root, "a.jpg", 1, Revision::none(), "photos/a.jpg", at(10))
        .unwrap();

    let again = db.adopt_file(root, "A.JPG", 1, Revision::none(), "photos/a.jpg", at(11));
    assert!(
        matches!(
            again,
            Err(MetadataError::Index(IndexError::CaseCollision { .. }))
        ),
        "adoption never takes a name that is already there: {again:?}"
    );

    let orphan = db.adopt_file(
        EntryId::new(),
        "b.jpg",
        1,
        Revision::none(),
        "photos/b.jpg",
        at(12),
    );
    assert!(
        matches!(
            orphan,
            Err(MetadataError::Index(IndexError::ParentNotFound { .. }))
        ),
        "got {orphan:?}"
    );

    let bad_name = db.adopt_file(root, "CON.txt", 1, Revision::none(), "x/CON.txt", at(13));
    assert!(
        matches!(
            bad_name,
            Err(MetadataError::Index(IndexError::Validation(_)))
        ),
        "got {bad_name:?}"
    );

    // the first entry is untouched by every refusal above
    assert_eq!(db.get(first.id).unwrap().object_key, "photos/a.jpg");
    assert_eq!(db.entry_count().unwrap(), 2);
}

#[test]
fn adoption_refuses_the_service_area_and_keys_it_cannot_carry() {
    let mut db = store();
    let root = db.root_id();

    let service = format!(".s3drive/data/{}", EntryId::new());
    let refused = db.adopt_file(root, "x.bin", 1, Revision::none(), &service, at(10));
    assert!(
        matches!(
            refused,
            Err(MetadataError::Index(IndexError::Mapping(
                MappingError::ServiceKey { .. }
            )))
        ),
        "a service key belongs to the id namespace, not to adoption: {refused:?}"
    );

    let empty = db.adopt_file(root, "x.bin", 1, Revision::none(), "", at(10));
    assert!(
        matches!(
            empty,
            Err(MetadataError::Index(IndexError::Mapping(
                MappingError::EmptyKey
            )))
        ),
        "got {empty:?}"
    );

    let long = "a".repeat(MAX_KEY_BYTES + 1);
    let too_long = db.adopt_file(root, "x.bin", 1, Revision::none(), &long, at(10));
    assert!(
        matches!(
            too_long,
            Err(MetadataError::Index(IndexError::Mapping(
                MappingError::KeyTooLong { .. }
            )))
        ),
        "got {too_long:?}"
    );
}

#[test]
fn native_mode_has_no_explicit_key_to_adopt() {
    let mut db = MetadataDb::open_in_memory(
        NamespaceMode::Native(NativeConfig::new("").unwrap()),
        at(1_700_000_000),
    )
    .unwrap();
    let root = db.root_id();
    let refused = db.adopt_file(root, "a.txt", 1, Revision::none(), "a.txt", at(10));
    assert!(
        matches!(refused, Err(MetadataError::AdoptRequiresManaged)),
        "native keys are the path and are derived, never stored: {refused:?}"
    );
}
