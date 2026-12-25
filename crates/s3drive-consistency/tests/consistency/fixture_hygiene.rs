//! The fixture's half of the contract: every fixture is on a tree nothing else
//! can see, and that tree is gone when the fixture is.
//!
//! Both halves used to fail. The name was `pid + instance`, so a run that
//! reused a pid from an earlier run opened the *earlier* run's `meta.db` and
//! reported `CaseCollision`/`CorruptRow` for rows it never wrote -- a flake
//! that went away on a retry. And the tree removal ran from `impl Drop` on the
//! fixture, before the sqlite handle was closed, so on Windows the removal
//! failed silently and the tree stayed.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_metadata::NamespaceStore;

use crate::support::Fixture;

#[test]
fn two_fixtures_never_share_a_store() {
    let mut first = Fixture::new("hygiene-same-tag");
    let second = Fixture::new("hygiene-same-tag");

    assert_ne!(first.dir.path(), second.dir.path());

    // a row written by one is invisible to the other: that is what a distinct
    // database means, and what a reused directory name quietly broke
    first.file("only-in-the-first.txt");
    let root = second.db.root_id();
    let entries = second
        .db
        .list_children(root)
        .expect("list children of the second fixture");
    assert!(
        entries
            .iter()
            .all(|entry| entry.name != "only-in-the-first.txt"),
        "the second fixture sees the first one's rows"
    );
}

#[test]
fn a_dropped_fixture_leaves_no_directory_behind() {
    let path = {
        let mut fixture = Fixture::new("hygiene-drop");
        fixture.file("payload.txt");
        let path = fixture.dir.to_path_buf();
        assert!(
            path.join("meta.db").is_file(),
            "the fixture should have opened a database at {}",
            path.join("meta.db").display()
        );
        path
    };

    assert!(
        !path.exists(),
        "fixture dir {} survived the fixture; on Windows this is what an open \
         database handle blocks, and it is why the temp folder filled up",
        path.display()
    );
}
