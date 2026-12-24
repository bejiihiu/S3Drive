//! Contract tests for s3drive-namespace: validation, case policies,
//! native/managed mapping, and the full index lifecycle.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::{Duration, SystemTime};

use s3drive_namespace::{
    CasePolicy, EntryKind, EntryState, InMemoryIndex, IndexError, LogicalPath, ManagedConfig,
    MappingError, NamespaceIndex, NamespaceMode, NativeConfig, NativeMapper, Revision,
    ValidationError, validate_segment,
};

fn t(secs: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(secs)
}

fn managed() -> InMemoryIndex {
    InMemoryIndex::new(NamespaceMode::Managed(ManagedConfig::default()), t(100)).unwrap()
}

fn native(prefix: &str) -> InMemoryIndex {
    InMemoryIndex::new(
        NamespaceMode::Native(NativeConfig::new(prefix).unwrap()),
        t(100),
    )
    .unwrap()
}

// ---------------------------------------------------------------------------
// segment validation
// ---------------------------------------------------------------------------

#[test]
fn forbidden_characters_are_typed_errors_not_renames() {
    for ch in ['<', '>', ':', '"', '|', '?', '*'] {
        let name = format!("a{ch}b.txt");
        let err = validate_segment(&name).unwrap_err();
        assert_eq!(
            err,
            ValidationError::InvalidCharacter {
                segment: name.clone(),
                character: ch,
            },
            "{name:?}"
        );
    }
    // separators inside a *segment* are invalid characters too
    for name in ["a/b", "a\\b"] {
        assert!(matches!(
            validate_segment(name),
            Err(ValidationError::InvalidCharacter { .. })
        ));
    }
    // control characters, incl. DEL
    for (name, cp) in [
        ("a\u{1}b", 1u32),
        ("a\u{1f}b", 0x1f),
        ("a\u{7f}b", 0x7f),
        ("a\tb", 9),
    ] {
        let err = validate_segment(name).unwrap_err();
        assert!(
            matches!(err, ValidationError::ControlCharacter { codepoint, .. } if codepoint == cp),
            "{name:?}: {err:?}"
        );
    }
}

#[test]
fn trailing_dot_and_space_are_rejected() {
    for (name, ch) in [
        ("file.txt.", '.'),
        ("file.txt ", ' '),
        ("name.", '.'),
        ("   ", ' '),
    ] {
        let err = validate_segment(name).unwrap_err();
        assert_eq!(
            err,
            ValidationError::TrailingCharacter {
                segment: name.to_owned(),
                character: ch,
            }
        );
    }
    // dots/spaces *inside* are fine
    assert!(validate_segment("my file.v2.txt").is_ok());
    assert!(validate_segment(" leading space.txt").is_ok());
}

#[test]
fn empty_dot_and_traversal_segments_are_rejected() {
    assert_eq!(validate_segment(""), Err(ValidationError::EmptySegment));
    assert_eq!(
        validate_segment("."),
        Err(ValidationError::DotSegment {
            segment: ".".into()
        })
    );
    assert_eq!(
        validate_segment(".."),
        Err(ValidationError::ParentTraversal {
            segment: "..".into()
        })
    );
}

#[test]
fn segment_length_limit_is_enforced_in_characters() {
    let at_limit = "x".repeat(255);
    assert!(validate_segment(&at_limit).is_ok());
    let over = "x".repeat(256);
    assert_eq!(
        validate_segment(&over).unwrap_err(),
        ValidationError::SegmentTooLong { len: 256, max: 255 }
    );
    // multibyte characters count once each, not per UTF-8 byte
    let wide = "файл".repeat(64); // 256 chars, 512 bytes
    assert_eq!(
        validate_segment(&wide).unwrap_err(),
        ValidationError::SegmentTooLong { len: 256, max: 255 }
    );
}

// ---------------------------------------------------------------------------
// path parsing
// ---------------------------------------------------------------------------

#[test]
fn parse_accepts_both_separators_and_root() {
    assert_eq!(LogicalPath::parse("").unwrap(), LogicalPath::root());
    assert_eq!(
        LogicalPath::parse("projects\\game/src\\main.rs")
            .unwrap()
            .to_posix(),
        "projects/game/src/main.rs"
    );
    assert_eq!(LogicalPath::parse("a/b").unwrap().to_windows(), "a\\b");
    assert_eq!(
        LogicalPath::parse_nonempty(""),
        Err(ValidationError::EmptyPath)
    );
}

#[test]
fn parse_rejects_absolute_empty_and_traversal_paths() {
    for bad in [
        "/a",
        "\\a",
        "C:\\a",
        "C:/a",
        "C:a",
        "\\\\server\\share",
        "\\\\?\\C:\\a",
    ] {
        assert!(
            matches!(
                LogicalPath::parse(bad),
                Err(ValidationError::AbsolutePath { .. })
            ),
            "{bad:?}"
        );
    }
    for bad in ["a//b", "a\\\\b", "a/b/", "a\\"] {
        assert_eq!(
            LogicalPath::parse(bad),
            Err(ValidationError::EmptySegment),
            "{bad:?}"
        );
    }
    assert!(matches!(
        LogicalPath::parse("a/./b"),
        Err(ValidationError::DotSegment { .. })
    ));
    assert!(matches!(
        LogicalPath::parse("a/../b"),
        Err(ValidationError::ParentTraversal { .. })
    ));
    assert!(matches!(
        LogicalPath::parse("../escape"),
        Err(ValidationError::ParentTraversal { .. })
    ));
}

#[test]
fn total_path_length_limit_is_enforced() {
    // 130 segments of 255 chars: 130*255 + 129 separators > 32767
    let seg = "x".repeat(255);
    let path = vec![seg.clone(); 130].join("/");
    let err = LogicalPath::parse(&path).unwrap_err();
    assert!(
        matches!(err, ValidationError::PathTooLong { .. }),
        "{err:?}"
    );
    // a deep-but-legal path parses
    let ok = vec![seg; 100].join("/");
    assert!(LogicalPath::parse(&ok).is_ok());
}

#[test]
fn logical_path_accessors_behave() {
    let p = LogicalPath::parse("a/b/c.txt").unwrap();
    assert_eq!(p.len(), 3);
    assert!(!p.is_empty() && !p.is_root());
    assert_eq!(p.file_name(), Some("c.txt"));
    assert_eq!(p.parent().unwrap().to_posix(), "a/b");
    assert_eq!(
        LogicalPath::parse("one").unwrap().parent().unwrap(),
        LogicalPath::root()
    );
    assert_eq!(LogicalPath::root().parent(), None);
    assert_eq!(p.join("d.txt").unwrap().to_posix(), "a/b/c.txt/d.txt");
    assert!(p.join("CON").is_err());
    assert_eq!(p.to_string(), "a/b/c.txt");
    assert_eq!("x/y".parse::<LogicalPath>().unwrap().to_posix(), "x/y");
}

// ---------------------------------------------------------------------------
// case policies + collisions (index level)
// ---------------------------------------------------------------------------

#[test]
fn insensitive_index_detects_case_collisions() {
    let mut idx = managed();
    let root = idx.root_id();
    let first = idx
        .create_file(root, "File.txt", 1, Revision::none(), t(1))
        .unwrap();
    let err = idx
        .create_file(root, "file.txt", 2, Revision::none(), t(2))
        .unwrap_err();
    assert_eq!(
        err,
        IndexError::CaseCollision {
            name: "file.txt".into(),
            existing_name: "File.txt".into(),
            existing_id: first.id,
        }
    );
    // lookup is case-insensitive too
    assert_eq!(
        idx.lookup_child(root, "FILE.TXT").unwrap().unwrap().id,
        first.id
    );
    // case-only rename of the same entry is allowed
    let renamed = idx.rename(first.id, "file.TXT", t(3)).unwrap();
    assert_eq!(renamed.name, "file.TXT");
    assert_eq!(renamed.id, first.id);
}

#[test]
fn sensitive_native_index_keeps_case_variants_apart() {
    let mut idx = native("");
    let root = idx.root_id();
    let upper = idx
        .create_file(root, "File.txt", 1, Revision::none(), t(1))
        .unwrap();
    let lower = idx
        .create_file(root, "file.txt", 2, Revision::none(), t(2))
        .unwrap();
    assert_ne!(upper.id, lower.id);
    assert_eq!(
        idx.lookup_child(root, "File.txt").unwrap().unwrap().id,
        upper.id
    );
    assert_eq!(
        idx.lookup_child(root, "file.txt").unwrap().unwrap().id,
        lower.id
    );
    // exact duplicate is AlreadyExists in sensitive mode
    let err = idx
        .create_file(root, "File.txt", 3, Revision::none(), t(3))
        .unwrap_err();
    assert!(matches!(err, IndexError::AlreadyExists { .. }), "{err:?}");
}

#[test]
fn collision_groups_are_reported_for_bucket_scans() {
    let insensitive =
        CasePolicy::Insensitive.collision_groups(&["A.txt", "a.TXT", "b.md", "B.md", "c.rs"]);
    assert_eq!(
        insensitive,
        vec![vec!["A.txt", "a.TXT"], vec!["b.md", "B.md"]]
    );
    assert!(
        CasePolicy::Sensitive
            .collision_groups(&["A.txt", "a.TXT"])
            .is_empty()
    );
}

// ---------------------------------------------------------------------------
// native mapping
// ---------------------------------------------------------------------------

#[test]
fn native_mapping_round_trips_in_both_directions() {
    let m = NativeMapper::new(NativeConfig::new("workspace/").unwrap());
    for (path, key) in [
        ("", "workspace/"),
        ("a.txt", "workspace/a.txt"),
        (
            "projects/game/src/main.rs",
            "workspace/projects/game/src/main.rs",
        ),
    ] {
        let parsed = LogicalPath::parse(path).unwrap();
        assert_eq!(m.path_to_key(&parsed).unwrap(), key, "path {path:?}");
        assert_eq!(m.key_to_path(key).unwrap(), parsed, "key {key:?}");
    }
    // directory placeholder keys map to the directory path
    assert_eq!(
        m.key_to_path("workspace/projects/game/")
            .unwrap()
            .to_posix(),
        "projects/game"
    );
    assert_eq!(
        m.entry_key(
            &LogicalPath::parse("projects/game").unwrap(),
            EntryKind::Directory,
            s3drive_namespace::EntryId::new()
        )
        .unwrap(),
        "workspace/projects/game/"
    );
}

#[test]
fn native_mapping_errors_are_explicit() {
    let m = NativeMapper::new(NativeConfig::new("ws").unwrap());
    assert!(matches!(
        m.key_to_path("other/a.txt"),
        Err(MappingError::KeyOutsidePrefix { .. })
    ));
    assert!(matches!(
        m.key_to_path("WS/a.txt"),
        Err(MappingError::KeyOutsidePrefix { .. })
    ));
    // windows-unsafe bucket keys are errors, never renamed
    for bad in ["ws/CON", "ws/a?b.txt", "ws/trailing.", "ws/a//b", "ws/a\\b"] {
        assert!(m.key_to_path(bad).is_err(), "{bad:?}");
    }
    assert_eq!(
        m.key_to_path("ws//"),
        Err(MappingError::Validation(ValidationError::EmptySegment))
    );
    // prefix configuration itself is validated
    assert!(NativeConfig::new("/abs").is_err());
    assert!(NativeConfig::new("a//b").is_err());
    assert!(NativeConfig::new("a/../b").is_err());
    assert!(NativeConfig::new("C:\\x").is_err());
}

#[test]
fn native_keys_over_1024_bytes_are_rejected() {
    let m = NativeMapper::new(NativeConfig::new("").unwrap());
    // 1025 bytes spread over segments that are each <= 255 chars
    let long = (0..5)
        .map(|_| "x".repeat(205))
        .collect::<Vec<_>>()
        .join("/");
    assert_eq!(long.len(), 1029);
    let path = LogicalPath::parse(&long).unwrap();
    assert!(matches!(
        m.path_to_key(&path),
        Err(MappingError::KeyTooLong { .. })
    ));
    let key = format!("{long}/f");
    assert!(matches!(
        m.key_to_path(&key),
        Err(MappingError::KeyTooLong { .. })
    ));
}

// ---------------------------------------------------------------------------
// index basics
// ---------------------------------------------------------------------------

#[test]
fn create_resolve_path_of_and_list_children() {
    let mut idx = managed();
    let root = idx.root_id();
    let projects = idx.create_dir(root, "projects", t(1)).unwrap();
    let game = idx.create_dir(projects.id, "game", t(2)).unwrap();
    let src = idx.create_dir(game.id, "src", t(3)).unwrap();
    let main = idx
        .create_file(
            src.id,
            "main.rs",
            42,
            Revision::new(Some("\"etag1\""), Some("v1")),
            t(4),
        )
        .unwrap();

    assert_eq!(main.size, 42);
    assert_eq!(main.revision.etag.as_deref(), Some("etag1"));
    assert_eq!(main.revision.version_id.as_deref(), Some("v1"));
    assert_eq!(main.created_at, t(4));
    assert_eq!(main.modified_at, t(4));
    assert_eq!(main.state, EntryState::Active);

    let resolved = idx.resolve_path_str("projects/game/src/main.rs").unwrap();
    assert_eq!(resolved.id, main.id);
    assert_eq!(idx.resolve_path(&LogicalPath::root()).unwrap().id, root);
    assert_eq!(
        idx.path_of(main.id).unwrap().to_posix(),
        "projects/game/src/main.rs"
    );
    assert_eq!(idx.path_of(root).unwrap(), LogicalPath::root());

    // children sorted by comparison key
    idx.create_file(root, "zeta.txt", 0, Revision::none(), t(5))
        .unwrap();
    idx.create_file(root, "alpha.txt", 0, Revision::none(), t(5))
        .unwrap();
    let names: Vec<String> = idx
        .list_children(root)
        .unwrap()
        .iter()
        .map(|r| r.name.clone())
        .collect();
    assert_eq!(names, vec!["alpha.txt", "projects", "zeta.txt"]);
    assert_eq!(idx.entry_count(), 7); // root + 3 dirs + main + 2 files
}

#[test]
fn resolve_errors_name_the_missing_segment() {
    let mut idx = managed();
    let root = idx.root_id();
    idx.create_dir(root, "here", t(1)).unwrap();
    let err = idx.resolve_path_str("here/not/there").unwrap_err();
    assert_eq!(
        err,
        IndexError::NotFound {
            path: "here/not/there".into(),
            segment: "not".into(),
        }
    );
    let file = idx
        .create_file(root, "f.txt", 1, Revision::none(), t(2))
        .unwrap();
    // file mid-path
    assert!(matches!(
        idx.resolve_path_str("f.txt/child"),
        Err(IndexError::NotDirectory { id }) if id == file.id
    ));
    // parent-is-file on create
    assert!(matches!(
        idx.create_file(file.id, "x", 0, Revision::none(), t(3)),
        Err(IndexError::NotDirectory { .. })
    ));
    // unknown parent
    let ghost = s3drive_namespace::EntryId::new();
    assert!(matches!(
        idx.create_dir(ghost, "x", t(3)),
        Err(IndexError::ParentNotFound { id }) if id == ghost
    ));
    assert!(matches!(
        idx.get(ghost),
        Err(IndexError::EntryNotFound { id }) if id == ghost
    ));
}

#[test]
fn create_validates_names_and_reserved_service_path() {
    let mut idx = managed();
    let root = idx.root_id();
    for bad in [
        "CON",
        "con.txt",
        "bad?.txt",
        "trailing ",
        "trailing.",
        "..",
        ".",
    ] {
        assert!(
            idx.create_file(root, bad, 0, Revision::none(), t(1))
                .is_err(),
            "{bad:?}"
        );
    }
    // the service prefix cannot be shadowed by a user entry (any case)
    for reserved in [".s3drive", ".S3DRIVE"] {
        let err = idx.create_dir(root, reserved, t(1)).unwrap_err();
        assert!(
            matches!(
                err,
                IndexError::Mapping(MappingError::ReservedServicePath { .. })
            ),
            "{reserved:?}: {err:?}"
        );
    }
    // but the same name deeper in the tree is a normal user dir
    let a = idx.create_dir(root, "a", t(1)).unwrap();
    assert!(idx.create_dir(a.id, ".s3drive", t(2)).is_ok());
}

#[test]
fn empty_directories_exist_in_managed_mode() {
    let mut idx = managed();
    let root = idx.root_id();
    let empty = idx.create_dir(root, "empty", t(1)).unwrap();
    assert_eq!(idx.list_children(empty.id).unwrap().len(), 0);
    assert_eq!(idx.resolve_path_str("empty").unwrap().id, empty.id);
    assert!(empty.object_key.starts_with(".s3drive/directory-index/"));
}

// ---------------------------------------------------------------------------
// rename / move semantics
// ---------------------------------------------------------------------------

#[test]
fn rename_keeps_id_and_updates_only_modified_time() {
    let mut idx = managed();
    let root = idx.root_id();
    let f = idx
        .create_file(root, "old.txt", 5, Revision::none(), t(10))
        .unwrap();
    let renamed = idx.rename(f.id, "new.txt", t(20)).unwrap();
    assert_eq!(renamed.id, f.id);
    assert_eq!(renamed.name, "new.txt");
    assert_eq!(renamed.created_at, t(10));
    assert_eq!(renamed.modified_at, t(20));
    assert!(idx.lookup_child(root, "old.txt").unwrap().is_none());
    assert_eq!(idx.lookup_child(root, "new.txt").unwrap().unwrap().id, f.id);
    // colliding rename fails and changes nothing
    idx.create_file(root, "taken.txt", 0, Revision::none(), t(21))
        .unwrap();
    assert!(idx.rename(f.id, "TAKEN.txt", t(22)).is_err());
    assert_eq!(idx.get(f.id).unwrap().name, "new.txt");
    // root cannot be renamed
    assert!(matches!(
        idx.rename(root, "x", t(23)),
        Err(IndexError::CannotModifyRoot { .. })
    ));
}

#[test]
fn managed_directory_rename_touches_no_object_keys() {
    let mut idx = managed();
    let root = idx.root_id();
    let game = idx.create_dir(root, "game", t(1)).unwrap();
    let src = idx.create_dir(game.id, "src", t(1)).unwrap();
    let main = idx
        .create_file(src.id, "main.rs", 9, Revision::none(), t(1))
        .unwrap();
    let logo = idx
        .create_file(game.id, "logo.png", 9, Revision::none(), t(1))
        .unwrap();
    let empty = idx.create_dir(game.id, "empty-dir", t(1)).unwrap();

    let ids = [game.id, src.id, main.id, logo.id, empty.id];
    let keys_before: Vec<String> = ids
        .iter()
        .map(|id| idx.get(*id).unwrap().object_key)
        .collect();

    let renamed = idx.rename(game.id, "engine", t(2)).unwrap();
    assert_eq!(renamed.id, game.id);

    // every object key — data AND index keys — byte-identical after rename:
    // managed rename is an index-only operation, no S3 object moves.
    let keys_after: Vec<String> = ids
        .iter()
        .map(|id| idx.get(*id).unwrap().object_key)
        .collect();
    assert_eq!(keys_before, keys_after);

    // paths follow the new name immediately
    assert_eq!(
        idx.path_of(main.id).unwrap().to_posix(),
        "engine/src/main.rs"
    );
    assert_eq!(
        idx.resolve_path_str("engine/src/main.rs").unwrap().id,
        main.id
    );
    assert_eq!(
        idx.resolve_path_str("engine/empty-dir").unwrap().id,
        empty.id
    );
    assert!(idx.resolve_path_str("game/src/main.rs").is_err());

    // and the file data key still parses back to the same entry id
    let cfg = ManagedConfig::default();
    assert_eq!(
        cfg.entry_id_from_service_key(&keys_after[2]).unwrap(),
        main.id
    );
}

#[test]
fn native_directory_rename_rewrites_keys_to_follow_the_path() {
    // contrast case: in native mode the key IS the path, so a rename must
    // move the key — the caller owes S3 object copies. the index makes that
    // visible instead of pretending otherwise.
    let mut idx = native("ws");
    let root = idx.root_id();
    let game = idx.create_dir(root, "game", t(1)).unwrap();
    let main = idx
        .create_file(game.id, "main.rs", 1, Revision::none(), t(1))
        .unwrap();
    assert_eq!(main.object_key, "ws/game/main.rs");
    idx.rename(game.id, "engine", t(2)).unwrap();
    assert_eq!(idx.get(main.id).unwrap().object_key, "ws/engine/main.rs");
    assert_eq!(idx.get(game.id).unwrap().object_key, "ws/engine/");
}

#[test]
fn move_to_reparents_and_rejects_cycles() {
    let mut idx = managed();
    let root = idx.root_id();
    let a = idx.create_dir(root, "a", t(1)).unwrap();
    let b = idx.create_dir(root, "b", t(1)).unwrap();
    let deep = idx.create_dir(a.id, "deep", t(1)).unwrap();
    let f = idx
        .create_file(a.id, "f.txt", 1, Revision::none(), t(1))
        .unwrap();
    let key_before = f.object_key.clone();

    let moved = idx.move_to(f.id, b.id, "g.txt", t(2)).unwrap();
    assert_eq!(moved.parent_id, Some(b.id));
    assert_eq!(moved.object_key, key_before); // managed: index-only move
    assert_eq!(idx.path_of(f.id).unwrap().to_posix(), "b/g.txt");
    assert!(idx.lookup_child(a.id, "f.txt").unwrap().is_none());

    // moving a dir into itself / its own descendant is a cycle
    assert!(matches!(
        idx.move_to(a.id, a.id, "a", t(3)),
        Err(IndexError::CyclicMove { .. })
    ));
    assert!(matches!(
        idx.move_to(a.id, deep.id, "a", t(3)),
        Err(IndexError::CyclicMove { .. })
    ));
    // moving into a file is NotDirectory; missing destination is ParentNotFound
    assert!(matches!(
        idx.move_to(f.id, f.id, "x", t(3)),
        Err(IndexError::NotDirectory { .. })
    ));
    let ghost = s3drive_namespace::EntryId::new();
    assert!(matches!(
        idx.move_to(f.id, ghost, "x", t(3)),
        Err(IndexError::ParentNotFound { .. })
    ));
    // moving onto the root is fine; moving the root is not
    assert!(idx.move_to(f.id, root, "f.txt", t(4)).is_ok());
    assert!(matches!(
        idx.move_to(root, b.id, "r", t(4)),
        Err(IndexError::CannotModifyRoot { .. })
    ));
}

// ---------------------------------------------------------------------------
// large-subtree rename (the fast path in managed mode)
// ---------------------------------------------------------------------------

/// The shape the criterion bench renames: 100 subdirectories of 100 files.
/// In managed mode the object keys are id-shaped, so the key walk is skipped
/// — these tests hold the correctness that walk used to imply.
#[test]
fn managed_large_subtree_rename_stays_correct() {
    let mut idx = managed();
    let root = idx.root_id();
    let big = idx.create_dir(root, "big", t(1)).unwrap();

    let mut sample = None;
    for d in 0..100 {
        let sub = idx.create_dir(big.id, &format!("sub{d:03}"), t(1)).unwrap();
        for f in 0..100 {
            let file = idx
                .create_file(
                    sub.id,
                    &format!("file{f:04}.dat"),
                    1,
                    Revision::none(),
                    t(1),
                )
                .unwrap();
            if d == 42 && f == 7 {
                sample = Some(file.id);
            }
        }
    }
    let sample = sample.unwrap();
    let count_before = idx.entry_count();
    let key_before = idx.get(sample).unwrap().object_key;

    let renamed = idx.rename(big.id, "renamed", t(2)).unwrap();
    assert_eq!(renamed.id, big.id);
    assert_eq!(renamed.name, "renamed");
    assert_eq!(idx.entry_count(), count_before);

    // the sampled descendant keeps its id-shaped key byte-for-byte
    assert_eq!(idx.get(sample).unwrap().object_key, key_before);

    // and the path follows the new name all the way down
    assert_eq!(
        idx.path_of(sample).unwrap().to_posix(),
        "renamed/sub042/file0007.dat"
    );
    assert_eq!(
        idx.resolve_path_str("renamed/sub042/file0007.dat")
            .unwrap()
            .id,
        sample
    );
    assert!(idx.resolve_path_str("big/sub042/file0007.dat").is_err());
    assert!(idx.resolve_path_str("renamed/sub042").is_ok());
}

/// Contrast case: native keys are the path, so a rename must rewrite every
/// descendant's key. The walk has to stay for this mode.
#[test]
fn native_large_subtree_rename_rewrites_every_descendant_key() {
    let mut idx = native("ws");
    let root = idx.root_id();
    let big = idx.create_dir(root, "big", t(1)).unwrap();

    let mut ids = Vec::new();
    for d in 0..20 {
        let sub = idx.create_dir(big.id, &format!("sub{d}"), t(1)).unwrap();
        for f in 0..10 {
            ids.push(
                idx.create_file(sub.id, &format!("f{f}.txt"), 1, Revision::none(), t(1))
                    .unwrap()
                    .id,
            );
        }
    }

    idx.rename(big.id, "renamed", t(2)).unwrap();
    for id in &ids {
        let key = idx.get(*id).unwrap().object_key;
        assert!(
            key.starts_with("ws/renamed/sub"),
            "key did not follow the path: {key}"
        );
    }
    assert_eq!(idx.get(big.id).unwrap().object_key, "ws/renamed/");
}

#[test]
fn managed_directory_rename_is_idempotent() {
    let mut idx = managed();
    let root = idx.root_id();
    let dir = idx.create_dir(root, "data", t(1)).unwrap();
    let file = idx
        .create_file(dir.id, "a.bin", 1, Revision::none(), t(1))
        .unwrap();
    let key = file.object_key.clone();

    // renaming to the current name is a no-op that succeeds
    assert_eq!(idx.rename(dir.id, "data", t(2)).unwrap().name, "data");

    // flipping the name back and forth keeps keys stable and paths consistent
    for (round, name) in ["data2", "data", "data3", "data"].iter().enumerate() {
        let rec = idx.rename(dir.id, name, t(3 + round as u64)).unwrap();
        assert_eq!(rec.name, *name);
        assert_eq!(idx.get(file.id).unwrap().object_key, key);
        assert_eq!(
            idx.path_of(file.id).unwrap().to_posix(),
            format!("{name}/a.bin")
        );
        assert_eq!(
            idx.resolve_path_str(&format!("{name}/a.bin")).unwrap().id,
            file.id
        );
    }
}

#[test]
fn managed_directory_rename_collision_leaves_the_tree_alone() {
    let mut idx = managed();
    let root = idx.root_id();
    let a = idx.create_dir(root, "a", t(1)).unwrap();
    let a_child = idx
        .create_file(a.id, "x.txt", 1, Revision::none(), t(1))
        .unwrap();
    let b = idx.create_dir(root, "b", t(1)).unwrap();
    let b_child = idx
        .create_file(b.id, "y.txt", 1, Revision::none(), t(1))
        .unwrap();
    let key_before = a_child.object_key.clone();

    // case-insensitive collision with the sibling directory
    let err = idx.rename(a.id, "B", t(2)).unwrap_err();
    assert!(
        matches!(
            err,
            IndexError::CaseCollision { .. } | IndexError::AlreadyExists { .. }
        ),
        "{err:?}"
    );

    // nothing moved: names, links and keys are as before
    assert_eq!(idx.get(a.id).unwrap().name, "a");
    assert_eq!(idx.get(b.id).unwrap().name, "b");
    assert_eq!(idx.get(a_child.id).unwrap().object_key, key_before);
    assert_eq!(idx.resolve_path_str("a/x.txt").unwrap().id, a_child.id);
    assert_eq!(idx.resolve_path_str("b/y.txt").unwrap().id, b_child.id);
}

#[test]
fn managed_large_directory_move_into_descendant_is_a_cycle() {
    let mut idx = managed();
    let root = idx.root_id();
    let big = idx.create_dir(root, "big", t(1)).unwrap();
    let big_id = big.id;
    let mut deepest = big;
    for d in 0..30 {
        deepest = idx
            .create_dir(deepest.id, &format!("sub{d}"), t(1))
            .unwrap();
    }
    let path_before = idx.path_of(deepest.id).unwrap().to_posix();

    // moving big under anything inside it is rejected before the key walk
    let err = idx.move_to(big_id, deepest.id, "big", t(2)).unwrap_err();
    assert!(matches!(err, IndexError::CyclicMove { .. }), "{err:?}");

    // and the tree is untouched
    assert_eq!(idx.resolve_path_str("big").unwrap().id, big_id);
    assert_eq!(idx.path_of(deepest.id).unwrap().to_posix(), path_before);
}

// ---------------------------------------------------------------------------
// delete-pending lifecycle
// ---------------------------------------------------------------------------

#[test]
fn delete_pending_lifecycle() {
    let mut idx = managed();
    let root = idx.root_id();
    let f = idx
        .create_file(root, "doomed.txt", 3, Revision::none(), t(1))
        .unwrap();

    // purge before delete-marking is an error, not a silent removal
    assert!(matches!(
        idx.purge(f.id),
        Err(IndexError::InvalidState { .. })
    ));

    // delete() marks pending (windows set_delete moment)
    let pending = idx.delete(f.id, t(2)).unwrap();
    assert_eq!(pending.state, EntryState::DeletePending);
    assert_eq!(pending.modified_at, t(2));
    assert!(pending.is_delete_pending());

    // still resolvable and listed, but frozen
    assert_eq!(idx.get(f.id).unwrap().state, EntryState::DeletePending);
    assert_eq!(idx.resolve_path_str("doomed.txt").unwrap().id, f.id);
    assert_eq!(idx.list_children(root).unwrap().len(), 1);
    assert!(matches!(
        idx.rename(f.id, "other.txt", t(3)),
        Err(IndexError::InvalidState { .. })
    ));
    assert!(matches!(
        idx.delete(f.id, t(3)),
        Err(IndexError::InvalidState { .. })
    ));
    assert!(matches!(
        idx.update_file(f.id, 9, Revision::none(), t(3)),
        Err(IndexError::InvalidState { .. })
    ));
    // its name stays occupied (case-insensitively, too)
    assert!(
        idx.create_file(root, "DOOMED.txt", 0, Revision::none(), t(3))
            .is_err()
    );

    // cancel brings it fully back
    let back = idx.cancel_delete(f.id, t(4)).unwrap();
    assert_eq!(back.state, EntryState::Active);
    assert!(idx.rename(f.id, "saved.txt", t(5)).is_ok());

    // delete again, then purge (windows cleanup moment): really gone
    idx.delete(f.id, t(6)).unwrap();
    idx.purge(f.id).unwrap();
    assert!(matches!(
        idx.get(f.id),
        Err(IndexError::EntryNotFound { .. })
    ));
    assert!(idx.resolve_path_str("saved.txt").is_err());
    assert!(idx.lookup_child(root, "saved.txt").unwrap().is_none());
    assert_eq!(idx.list_children(root).unwrap().len(), 0);

    // and the name is reusable immediately, under a fresh id
    let reborn = idx
        .create_file(root, "saved.txt", 1, Revision::none(), t(7))
        .unwrap();
    assert_ne!(reborn.id, f.id);
}

#[test]
fn delete_pending_directories_must_be_empty_and_cannot_have_children() {
    let mut idx = managed();
    let root = idx.root_id();
    let dir = idx.create_dir(root, "d", t(1)).unwrap();
    let kid = idx
        .create_file(dir.id, "kid.txt", 1, Revision::none(), t(1))
        .unwrap();

    // non-empty dir cannot be marked
    assert!(matches!(
        idx.delete(dir.id, t(2)),
        Err(IndexError::DirectoryNotEmpty { .. })
    ));

    // empty it (bottom-up: kid first), then marking works
    idx.delete(kid.id, t(2)).unwrap();
    assert!(idx.delete(dir.id, t(2)).is_err()); // pending kid still occupies
    idx.purge(kid.id).unwrap();
    assert_eq!(
        idx.delete(dir.id, t(3)).unwrap().state,
        EntryState::DeletePending
    );

    // no new children under a pending dir
    assert!(matches!(
        idx.create_file(dir.id, "x.txt", 0, Revision::none(), t(4)),
        Err(IndexError::InvalidState { .. })
    ));
    idx.purge(dir.id).unwrap();
    assert!(idx.get(dir.id).is_err());

    // root is undeletable, unpurgeable
    assert!(matches!(
        idx.delete(root, t(5)),
        Err(IndexError::CannotModifyRoot { .. })
    ));
    assert!(matches!(
        idx.purge(root),
        Err(IndexError::CannotModifyRoot { .. })
    ));
}

// ---------------------------------------------------------------------------
// revision updates
// ---------------------------------------------------------------------------

#[test]
fn update_file_records_size_and_revision() {
    let mut idx = managed();
    let root = idx.root_id();
    let f = idx
        .create_file(root, "data.bin", 10, Revision::new(Some("e1"), None), t(1))
        .unwrap();
    let updated = idx
        .update_file(f.id, 25, Revision::new(Some("\"e2\""), Some("v9")), t(5))
        .unwrap();
    assert_eq!(updated.size, 25);
    assert_eq!(updated.revision.etag.as_deref(), Some("e2"));
    assert_eq!(updated.revision.version_id.as_deref(), Some("v9"));
    assert_eq!(updated.modified_at, t(5));
    assert_eq!(updated.created_at, t(1));

    let dir = idx.create_dir(root, "dir", t(6)).unwrap();
    assert!(matches!(
        idx.update_file(dir.id, 1, Revision::none(), t(7)),
        Err(IndexError::InvalidState { .. })
    ));
    let ghost = s3drive_namespace::EntryId::new();
    assert!(idx.update_file(ghost, 1, Revision::none(), t(7)).is_err());
}
