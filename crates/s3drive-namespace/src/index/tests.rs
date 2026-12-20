use std::time::{Duration, SystemTime};

use crate::mapping::{ManagedConfig, NativeConfig};

use super::{EntryId, InMemoryIndex, NamespaceIndex, NamespaceMode, Revision};

fn t(secs: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(secs)
}

#[test]
fn revision_strips_etag_quotes() {
    let r = Revision::new(Some("\"abc123\""), Some("v42"));
    assert_eq!(r.etag.as_deref(), Some("abc123"));
    assert_eq!(r.version_id.as_deref(), Some("v42"));
    let empty = Revision::new(Some("\"\""), Some(""));
    assert_eq!(empty, Revision::none());
}

#[test]
fn entry_id_round_trips_through_text() {
    let id = EntryId::new();
    assert_eq!(id.to_string().parse::<EntryId>().unwrap(), id);
    assert!(EntryId::root().is_root());
    assert!("nope".parse::<EntryId>().is_err());
}

#[test]
fn managed_root_key_is_the_index_key() {
    let idx = InMemoryIndex::new(NamespaceMode::Managed(ManagedConfig::default()), t(1)).unwrap();
    let root = idx.get(idx.root_id()).unwrap();
    assert_eq!(
        root.object_key,
        ".s3drive/directory-index/00000000-0000-0000-0000-000000000000"
    );
    assert_eq!(root.name, "");
}

#[test]
fn native_root_key_is_the_bare_prefix() {
    let idx = InMemoryIndex::new(
        NamespaceMode::Native(NativeConfig::new("ws").unwrap()),
        t(1),
    )
    .unwrap();
    assert_eq!(idx.get(idx.root_id()).unwrap().object_key, "ws/");
}
