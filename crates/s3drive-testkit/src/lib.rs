//! Test-only fixtures.
//!
//! The one thing here is [`TestDir`]: a directory under the system temp folder
//! with a name nothing else can collide with, which deletes itself when the
//! last handle to it is dropped. Tests that need a scratch tree on disk should
//! take one of these instead of calling [`std::env::temp_dir`] by hand, because
//! a hand-rolled path leaks on every panic and every `?` that returns early,
//! and soon fills the temp folder with thousands of abandoned trees.
//!
//! Two rules that matter on Windows:
//!
//! * the handle that keeps the files open -- a sqlite connection, a staging
//!   file -- has to be gone before the tree is removed, and *the order depends
//!   on how the guard is held*:
//!   - a **struct field** drops in declaration order, so the guard is the last
//!     field (after the database, the engine, the cache);
//!   - a **local** -- including a `let (a, b) = ...` binding -- drops in
//!     reverse declaration order, so the guard comes *first*, or the tree is
//!     removed while the handle is still open.
//!
//!   Get it backwards and every test still passes while the temp folder fills
//!   up, so count the directories a run leaves behind, not just its verdict.
//! * removal is best effort. A file another process still holds cannot be
//!   deleted, and that is a warning on stderr, never a failed test.

#![deny(unsafe_code)]

use std::fmt;
use std::io;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Bumped for every directory this process asks for, so two calls in the same
/// nanosecond still differ.
static SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// A throwaway directory tree.
///
/// Cloning is cheap and shares the tree: the directory goes away when the last
/// clone is dropped, which is what a harness that hands its state to a second
/// engine (a "restart") needs.
#[derive(Clone)]
pub struct TestDir(Arc<Tree>);

struct Tree {
    path: PathBuf,
    /// Set by [`TestDir::keep`]: leave the tree behind for a human to look at.
    keep: AtomicBool,
}

impl TestDir {
    /// A fresh directory under the system temp folder.
    ///
    /// `tag` is only there to make the name readable in a failure message or a
    /// `ls`; it carries no uniqueness.
    #[must_use]
    pub fn new(tag: &str) -> Self {
        Self::at(std::env::temp_dir(), tag)
    }

    /// A fresh directory under `base`.
    #[must_use]
    pub fn at(base: impl AsRef<Path>, tag: &str) -> Self {
        let base = base.as_ref();
        let path = base.join(format!(
            "s3drive-test-{}-{}",
            sanitized(tag),
            unique_suffix()
        ));
        if let Err(error) = std::fs::create_dir_all(base) {
            panic!("cannot create test base {}: {error}", base.display());
        }
        // create_dir, not create_dir_all: the name is unique by construction, so
        // an "already exists" here means the uniqueness broke, and that is worth
        // a loud failure instead of silently reusing someone else's database.
        if let Err(error) = std::fs::create_dir(&path) {
            panic!("cannot create test dir {}: {error}", path.display());
        }
        Self(Arc::new(Tree {
            path,
            keep: AtomicBool::new(false),
        }))
    }

    /// Take over a tree that already exists.
    ///
    /// For paths that cross a process boundary: a killed child is restarted
    /// from the directory its parent made, and the parent still owns the
    /// removal. Adopting the *same* path twice would schedule two removals;
    /// the second is a no-op because the tree is already gone.
    #[must_use]
    pub fn adopt(path: impl Into<PathBuf>) -> Self {
        Self(Arc::new(Tree {
            path: path.into(),
            keep: AtomicBool::new(false),
        }))
    }

    pub fn path(&self) -> &Path {
        &self.0.path
    }

    /// Leave the tree on disk when the guard drops. For a test being debugged
    /// by hand; never in code that passes.
    pub fn keep(&self) {
        self.0.keep.store(true, Ordering::Relaxed);
    }
}

impl Deref for TestDir {
    type Target = Path;

    fn deref(&self) -> &Path {
        self.path()
    }
}

impl AsRef<Path> for TestDir {
    fn as_ref(&self) -> &Path {
        self.path()
    }
}

/// So a guard can be handed to a constructor that takes `impl AsRef<OsStr>` or
/// `impl Into<PathBuf>` (`CacheEngine::open`, `Repository::at`, ...).
impl AsRef<std::ffi::OsStr> for TestDir {
    fn as_ref(&self) -> &std::ffi::OsStr {
        self.path().as_os_str()
    }
}

impl fmt::Debug for TestDir {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("TestDir").field(&self.0.path).finish()
    }
}

impl fmt::Display for TestDir {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0.path.display())
    }
}

impl Drop for Tree {
    fn drop(&mut self) {
        if self.keep.load(Ordering::Relaxed) {
            return;
        }
        if let Err(error) = remove_tree(&self.path) {
            // a test that passed should not fail on cleanup, but a tree that
            // stays behind is the whole bug this guard exists to stop, so say so
            eprintln!(
                "warning: test dir {} left behind: {error}",
                self.path.display()
            );
        }
    }
}

/// Remove a tree, best effort, including the read-only files Windows refuses to
/// unlink on the first try.
///
/// A missing tree is success: something else (a test of its own deletion path,
/// a crash sweep) may have removed it already.
pub fn remove_tree(path: &Path) -> io::Result<()> {
    match std::fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(first) => {
            clear_read_only(path);
            match std::fs::remove_dir_all(path) {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
                // report the first error: the retry's "not empty" is a symptom,
                // the original "access denied" is the cause
                Err(_) => Err(first),
            }
        }
    }
}

/// Drop the read-only flag from everything under `path`, so a retried removal
/// can unlink it. A test that pins a read-only volume on purpose leaves exactly
/// such files behind.
#[cfg(windows)]
#[allow(deprecated, clippy::permissions_set_readonly_false)]
fn clear_read_only(path: &Path) {
    let mut pending = vec![path.to_path_buf()];
    while let Some(current) = pending.pop() {
        let Ok(metadata) = std::fs::symlink_metadata(&current) else {
            continue;
        };
        if metadata.permissions().readonly() {
            let mut permissions = metadata.permissions();
            permissions.set_readonly(false);
            let _ = std::fs::set_permissions(&current, permissions);
        }
        if metadata.is_dir()
            && let Ok(entries) = std::fs::read_dir(&current)
        {
            pending.extend(entries.flatten().map(|entry| entry.path()));
        }
    }
}

#[cfg(not(windows))]
fn clear_read_only(_path: &Path) {}

/// `pid-nanos-sequence-nonce`: unique across processes, across runs of the same
/// process, and across threads inside a run. A reused pid is the case that used
/// to hand a test someone else's database.
fn unique_suffix() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or(0);
    let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let mut nonce = uuid::Uuid::now_v7().simple().to_string();
    nonce.truncate(8);
    format!("{}-{nanos}-{sequence}-{nonce}", std::process::id())
}

fn sanitized(tag: &str) -> String {
    let name: String = tag
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '-'
            }
        })
        .collect();
    if name.is_empty() {
        "dir".to_owned()
    } else {
        name
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn two_dirs_in_one_process_do_not_collide() {
        let first = TestDir::new("same-tag");
        let second = TestDir::new("same-tag");

        assert_ne!(first.path(), second.path());
        assert!(first.is_dir(), "{first}");
        assert!(second.is_dir(), "{second}");
    }

    #[test]
    fn a_reused_pid_cannot_hand_a_test_an_old_tree() {
        // the name a run would have picked for itself two runs ago: same pid,
        // same tag, older clock. it must not be the name this run picks.
        let stale = TestDir::new("reused");
        let stale_path = stale.path().to_path_buf();
        std::fs::write(stale_path.join("meta.db"), b"from an older run").unwrap();

        let fresh = TestDir::new("reused");

        assert_ne!(fresh.path(), stale_path.as_path());
        assert!(
            !fresh.join("meta.db").exists(),
            "a fresh tree must start empty, not inherit {}",
            stale_path.display()
        );
    }

    #[test]
    fn drop_removes_the_tree_with_everything_in_it() {
        let path = {
            let dir = TestDir::new("drop");
            std::fs::create_dir_all(dir.join("staging/blocks")).unwrap();
            std::fs::write(dir.join("staging/blocks/0.bin"), b"bytes").unwrap();
            std::fs::write(dir.join("meta.db"), b"db").unwrap();
            dir.path().to_path_buf()
        };

        assert!(!path.exists(), "{} survived its guard", path.display());
    }

    #[test]
    fn a_clone_keeps_the_tree_until_the_last_handle_is_gone() {
        let dir = TestDir::new("clone");
        let path = dir.path().to_path_buf();
        let second = dir.clone();

        drop(dir);

        assert!(path.is_dir(), "the surviving clone lost its tree");
        drop(second);
        assert!(
            !path.exists(),
            "{} survived the last handle",
            path.display()
        );
    }

    #[test]
    fn a_tree_that_already_vanished_is_not_an_error() {
        let dir = TestDir::new("vanished");
        let path = dir.path().to_path_buf();
        std::fs::remove_dir_all(&path).unwrap();

        // dropping must neither panic nor treat "gone" as a failure
        drop(dir);

        assert!(remove_tree(&path).is_ok());
    }

    #[test]
    fn keep_leaves_the_tree_for_a_human() {
        let dir = TestDir::new("kept");
        let path = dir.path().to_path_buf();
        std::fs::write(path.join("meta.db"), b"db").unwrap();
        dir.keep();

        drop(dir);

        assert!(path.is_dir(), "keep() did not keep {}", path.display());
        remove_tree(&path).unwrap();
    }

    #[test]
    fn adopt_removes_a_tree_it_did_not_create() {
        let dir = TestDir::new("adopt");
        let path = dir.path().to_path_buf();
        dir.keep();
        drop(dir);
        assert!(path.is_dir());

        let adopted = TestDir::adopt(&path);
        assert_eq!(adopted.path(), path.as_path());
        drop(adopted);

        assert!(!path.exists(), "{} survived adoption", path.display());
    }

    #[test]
    fn dropping_with_a_file_in_use_does_not_panic() {
        let dir = TestDir::new("busy");
        let path = dir.path().to_path_buf();
        let held = dir.join("held.bin");
        std::fs::write(&held, b"bytes").unwrap();
        let handle = open_without_delete_share(&held);

        // a file that is still open is the normal case for a fixture that forgot
        // to close its database; the guard must cope, never fail the test
        drop(dir);

        drop(handle);
        // once the handle is gone the tree has to be removable, or it leaked
        remove_tree(&path).unwrap();
        assert!(
            !path.exists(),
            "{} could not be removed later",
            path.display()
        );
    }

    #[cfg(windows)]
    #[test]
    fn remove_tree_reports_a_file_it_cannot_unlink() {
        let dir = TestDir::new("locked");
        let path = dir.path().to_path_buf();
        let held = dir.join("held.bin");
        std::fs::write(&held, b"bytes").unwrap();
        let handle = open_without_delete_share(&held);

        let refused = remove_tree(&path);

        assert!(
            refused.is_err(),
            "a file without delete sharing must refuse removal"
        );
        drop(handle);
        remove_tree(&path).unwrap();
    }

    #[cfg(windows)]
    fn open_without_delete_share(path: &Path) -> std::fs::File {
        use std::os::windows::fs::OpenOptionsExt;
        // FILE_SHARE_READ only: no FILE_SHARE_DELETE, so the file cannot be
        // unlinked while this handle lives -- exactly a database still open
        const FILE_SHARE_READ: u32 = 0x0000_0001;
        std::fs::OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_READ)
            .open(path)
            .unwrap()
    }

    #[cfg(not(windows))]
    fn open_without_delete_share(path: &Path) -> std::fs::File {
        // nowhere else can hold a file against unlink the same way; opening it
        // is enough to prove the guard copes with a live handle
        std::fs::File::open(path).unwrap()
    }
}
