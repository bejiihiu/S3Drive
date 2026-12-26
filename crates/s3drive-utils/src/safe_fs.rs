//! Local filesystem operations that refuse reparse points (symlinks and NTFS
//! junctions) on every component of the path.
//!
//! A local data directory (staging, chunk spool, cache, control files) is not a
//! place where a link is benign: a junction planted under it turns an
//! id-derived path into a write elsewhere on the disk. Every helper walks the
//! ancestors, refuses a component carrying `FILE_ATTRIBUTE_REPARSE_POINT`, and
//! opens the final component with `FILE_FLAG_OPEN_REPARSE_POINT` so a link
//! swapped in between is opened as itself and refused by its attributes.
//! `.`/`..` components are refused outright -- callers build these paths from
//! ids, so a path with `..` is a bug or an escape attempt.
//!
//! Non-Windows fallback: the same walk checks `symlink_metadata` for symlinks;
//! the shipped build is Windows. Known limit without unsafe FFI: a junction
//! swapped into an *intermediate* directory between the check and the open is
//! still traversed by the OS; the final component is protected by the flag.

use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use thiserror::Error;

#[cfg(windows)]
use std::os::windows::fs::{MetadataExt, OpenOptionsExt};

#[cfg(windows)]
const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;

/// `FILE_FLAG_OPEN_REPARSE_POINT`: open the link itself, never its target.
#[cfg(windows)]
const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Why a safe local filesystem operation was refused.
#[derive(Debug, Error)]
pub enum SafeFsError {
    /// The path has a `..` component.
    #[error("path {path} contains a `..` component, which a local data path must not have")]
    ParentComponent { path: PathBuf },
    /// The path or one of its ancestors is a reparse point.
    #[error(
        "path {path} is a reparse point (a symlink or junction); refusing to follow it outside \
         the data directory"
    )]
    ReparsePoint { path: PathBuf },
    /// An existing component is not a directory where a directory is needed.
    #[error("path {path} exists and is not a directory")]
    NotADirectory { path: PathBuf },
    /// The path has no final file name (it names a root or a directory).
    #[error("path {path} has no file name to write or remove")]
    NoFileName { path: PathBuf },
    /// The OS refused the operation.
    #[error("{action} {path}: {source}")]
    Io {
        action: &'static str,
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
}

fn io_error(action: &'static str, path: &Path, source: std::io::Error) -> SafeFsError {
    SafeFsError::Io {
        action,
        path: path.to_path_buf(),
        source,
    }
}

#[cfg(windows)]
fn is_reparse(metadata: &fs::Metadata) -> bool {
    metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
}

#[cfg(not(windows))]
fn is_reparse(metadata: &fs::Metadata) -> bool {
    metadata.file_type().is_symlink()
}

fn reject_parent_components(path: &Path) -> Result<(), SafeFsError> {
    if path
        .components()
        .any(|component| matches!(component, Component::ParentDir))
    {
        return Err(SafeFsError::ParentComponent {
            path: path.to_path_buf(),
        });
    }
    Ok(())
}

/// Check that `path` and every ancestor that exists is not a reparse point.
///
/// Missing components are fine: they are about to be created as real
/// directories/files. An existing component that is a reparse point is
/// refused by name.
pub fn ensure_no_reparse(path: &Path) -> Result<(), SafeFsError> {
    reject_parent_components(path)?;
    for ancestor in path.ancestors() {
        if ancestor.as_os_str().is_empty() {
            continue;
        }
        match fs::symlink_metadata(ancestor) {
            Ok(metadata) => {
                if is_reparse(&metadata) {
                    return Err(SafeFsError::ReparsePoint {
                        path: ancestor.to_path_buf(),
                    });
                }
            }
            Err(error) if error.kind() == ErrorKind::NotFound => continue,
            Err(source) => return Err(io_error("could not inspect", ancestor, source)),
        }
    }
    Ok(())
}

/// Refuse a handle that ended up on a reparse point despite the pre-check.
fn ensure_handle_not_reparse(file: &File, path: &Path) -> Result<(), SafeFsError> {
    let metadata = file
        .metadata()
        .map_err(|source| io_error("could not inspect", path, source))?;
    if is_reparse(&metadata) {
        return Err(SafeFsError::ReparsePoint {
            path: path.to_path_buf(),
        });
    }
    Ok(())
}

fn open_options_with_reparse_flag() -> OpenOptions {
    let mut options = OpenOptions::new();
    #[cfg(windows)]
    options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    options
}

/// Read a whole file, refusing any reparse point on the way to it.
pub fn read(path: &Path) -> Result<Vec<u8>, SafeFsError> {
    ensure_no_reparse(path)?;
    let mut options = open_options_with_reparse_flag();
    options.read(true);
    let mut file = options
        .open(path)
        .map_err(|source| io_error("could not open", path, source))?;
    ensure_handle_not_reparse(&file, path)?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|source| io_error("could not read", path, source))?;
    Ok(bytes)
}

/// Write a whole file (create or truncate), refusing reparse points.
///
/// Not atomic: a crash mid-write leaves a partial file. Use [`write_atomic`]
/// when the old content has to survive a failed write.
pub fn write(path: &Path, bytes: &[u8]) -> Result<(), SafeFsError> {
    ensure_no_reparse(path)?;
    let mut options = open_options_with_reparse_flag();
    // open without truncating first: if the target is a reparse point that the
    // pre-check missed, the handle shows it and nothing has been destroyed yet.
    options.write(true).create(true);
    let mut file = options
        .open(path)
        .map_err(|source| io_error("could not open", path, source))?;
    ensure_handle_not_reparse(&file, path)?;
    file.set_len(0)
        .map_err(|source| io_error("could not truncate", path, source))?;
    file.write_all(bytes)
        .map_err(|source| io_error("could not write", path, source))?;
    Ok(())
}

/// Write a whole file via a sibling temporary file and a rename, refusing
/// reparse points at every step.
///
/// The temporary file is created in the same directory, synced, and renamed
/// over the target. On Windows an existing target is removed first (rename
/// over a file is not a replace there), exactly like the cache's atomic write;
/// a crash in that gap leaves no target rather than a mangled one.
pub fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), SafeFsError> {
    let Some(file_name) = path.file_name() else {
        return Err(SafeFsError::NoFileName {
            path: path.to_path_buf(),
        });
    };
    let parent = path.parent().unwrap_or_else(|| Path::new(""));
    ensure_no_reparse(parent)?;
    ensure_no_reparse(path)?;

    let mut tmp_name = file_name.to_os_string();
    tmp_name.push(format!(
        ".tmp-{}-{}",
        std::process::id(),
        TMP_COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    let tmp = parent.join(tmp_name);

    let written = (|| -> Result<(), SafeFsError> {
        let mut options = open_options_with_reparse_flag();
        options.write(true).create_new(true);
        let mut file = options
            .open(&tmp)
            .map_err(|source| io_error("could not create", &tmp, source))?;
        ensure_handle_not_reparse(&file, &tmp)?;
        file.write_all(bytes)
            .map_err(|source| io_error("could not write", &tmp, source))?;
        file.sync_all()
            .map_err(|source| io_error("could not sync", &tmp, source))?;
        Ok(())
    })();
    if let Err(error) = written {
        let _ = fs::remove_file(&tmp);
        return Err(error);
    }

    let replaced = (|| -> Result<(), SafeFsError> {
        ensure_no_reparse(parent)?;
        ensure_no_reparse(path)?;
        #[cfg(windows)]
        match fs::symlink_metadata(path) {
            Ok(_) => {
                fs::remove_file(path)
                    .map_err(|source| io_error("could not replace", path, source))?;
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(source) => return Err(io_error("could not inspect", path, source)),
        }
        fs::rename(&tmp, path).map_err(|source| io_error("could not replace", path, source))?;
        Ok(())
    })();
    if let Err(error) = replaced {
        let _ = fs::remove_file(&tmp);
        return Err(error);
    }
    Ok(())
}

/// Create a directory and its missing parents one component at a time,
/// refusing reparse points and non-directories along the way.
pub fn create_dir_all(path: &Path) -> Result<(), SafeFsError> {
    reject_parent_components(path)?;
    if path.as_os_str().is_empty() {
        return Ok(());
    }
    let mut current = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(_) => {
                current.push(component);
                continue;
            }
            Component::CurDir => continue,
            Component::ParentDir => {
                return Err(SafeFsError::ParentComponent {
                    path: path.to_path_buf(),
                });
            }
            Component::RootDir | Component::Normal(_) => current.push(component),
        }
        ensure_directory_component(&current)?;
    }
    Ok(())
}

fn ensure_directory_component(path: &Path) -> Result<(), SafeFsError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => check_directory_metadata(path, &metadata),
        Err(error) if error.kind() == ErrorKind::NotFound => match fs::create_dir(path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {
                let metadata = fs::symlink_metadata(path)
                    .map_err(|source| io_error("could not inspect", path, source))?;
                check_directory_metadata(path, &metadata)
            }
            Err(source) => Err(io_error("could not create directory", path, source)),
        },
        Err(source) => Err(io_error("could not inspect", path, source)),
    }
}

fn check_directory_metadata(path: &Path, metadata: &fs::Metadata) -> Result<(), SafeFsError> {
    if is_reparse(metadata) {
        return Err(SafeFsError::ReparsePoint {
            path: path.to_path_buf(),
        });
    }
    if !metadata.is_dir() {
        return Err(SafeFsError::NotADirectory {
            path: path.to_path_buf(),
        });
    }
    Ok(())
}

/// Remove one file, refusing reparse points. Returns whether the file existed.
///
/// Only a file: a directory or a link to one is refused, never recursively
/// removed. Missing is `Ok(false)` so cleanup loops do not have to special-case
/// a race with another sweeper.
pub fn remove_file(path: &Path) -> Result<bool, SafeFsError> {
    ensure_no_reparse(path)?;
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            if is_reparse(&metadata) {
                return Err(SafeFsError::ReparsePoint {
                    path: path.to_path_buf(),
                });
            }
            if metadata.is_dir() {
                return Err(SafeFsError::NotADirectory {
                    path: path.to_path_buf(),
                });
            }
        }
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        Err(source) => return Err(io_error("could not inspect", path, source)),
    }
    match fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(source) => Err(io_error("could not remove", path, source)),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    static NEXT_SCRATCH: AtomicU64 = AtomicU64::new(0);

    /// A temp directory that removes itself, including junction links, without
    /// walking through them.
    struct Scratch {
        root: PathBuf,
    }

    impl Scratch {
        fn new(tag: &str) -> Self {
            let root = std::env::temp_dir().join(format!(
                "s3drive-safe-fs-{tag}-{}-{}",
                std::process::id(),
                NEXT_SCRATCH.fetch_add(1, Ordering::Relaxed)
            ));
            remove_tree(&root);
            fs::create_dir_all(&root).unwrap();
            Self { root }
        }

        fn path(&self) -> &Path {
            &self.root
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            remove_tree(&self.root);
        }
    }

    /// Walk a scratch tree without following links: a reparse-point entry is
    /// unlinked as itself, real directories are walked.
    fn remove_tree(path: &Path) {
        for entry in fs::read_dir(path).into_iter().flatten().flatten() {
            let child = entry.path();
            let Ok(metadata) = fs::symlink_metadata(&child) else {
                continue;
            };
            if is_reparse(&metadata) {
                if metadata.is_dir() {
                    let _ = fs::remove_dir(&child);
                } else {
                    let _ = fs::remove_file(&child);
                }
            } else if metadata.is_dir() {
                remove_tree(&child);
            }
        }
        let _ = fs::remove_dir(path);
    }

    fn leftovers(dir: &Path) -> Vec<std::ffi::OsString> {
        fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect()
    }

    #[test]
    fn write_read_replace_and_remove_roundtrip() {
        let scratch = Scratch::new("roundtrip");
        let nested = scratch.path().join("a").join("b");
        create_dir_all(&nested).unwrap();
        assert!(nested.is_dir());

        let target = nested.join("chunk.bin");
        write(&target, b"first").unwrap();
        assert_eq!(read(&target).unwrap(), b"first");
        // writing again truncates rather than leaving the tail behind
        write(&target, b"second-longer").unwrap();
        write(&target, b"short").unwrap();
        assert_eq!(read(&target).unwrap(), b"short");

        write_atomic(&target, b"atomic").unwrap();
        assert_eq!(read(&target).unwrap(), b"atomic");
        assert_eq!(
            leftovers(&nested),
            vec![std::ffi::OsString::from("chunk.bin")]
        );

        assert!(remove_file(&target).unwrap());
        assert!(!remove_file(&target).unwrap());
        assert!(matches!(read(&target), Err(SafeFsError::Io { .. })));
    }

    #[test]
    fn refuses_parent_components_before_touching_the_disk() {
        let scratch = Scratch::new("parent");
        let escape = scratch.path().join("..").join("escape.bin");
        for result in [
            ensure_no_reparse(&escape),
            read(&escape).map(|_| ()),
            write(&escape, b"x"),
            write_atomic(&escape, b"x"),
            create_dir_all(&escape),
            remove_file(&escape).map(|_| ()),
        ] {
            assert!(matches!(result, Err(SafeFsError::ParentComponent { .. })));
        }
        let dot = Path::new(".");
        assert!(dot.file_name().is_none());
        assert!(matches!(
            write_atomic(dot, b"x"),
            Err(SafeFsError::NoFileName { .. })
        ));
    }

    #[test]
    fn a_failed_atomic_write_cleans_up_its_temporary_file() {
        let scratch = Scratch::new("cleanup");
        let target = scratch.path().join("occupied");
        create_dir_all(&target).unwrap();
        assert!(matches!(
            write_atomic(&target, b"x"),
            Err(SafeFsError::Io { .. })
        ));
        assert_eq!(
            leftovers(scratch.path()),
            vec![std::ffi::OsString::from("occupied")],
            "the .tmp file must not outlive the failed replace"
        );
    }

    #[cfg(windows)]
    #[test]
    fn refuses_a_junction_on_any_component_and_never_writes_outside() {
        let outside = Scratch::new("junction-outside");
        let inside = Scratch::new("junction-inside");
        let link = inside.path().join("linked");
        let made = std::process::Command::new("cmd")
            .args(["/C", "mklink", "/J"])
            .arg(&link)
            .arg(outside.path())
            .status()
            .is_ok_and(|status| status.success());
        assert!(
            made,
            "mklink /J failed; the test needs an NTFS temp directory"
        );
        assert!(is_reparse(&fs::symlink_metadata(&link).unwrap()));

        let target = link.join("escape.bin");
        let refused: [Result<(), SafeFsError>; 5] = [
            write_atomic(&target, b"boom"),
            write(&target, b"boom"),
            read(&target).map(|_| ()),
            create_dir_all(&link.join("sub")),
            remove_file(&link.join("any")).map(|_| ()),
        ];
        for result in refused {
            assert!(matches!(result, Err(SafeFsError::ReparsePoint { .. })));
        }
        assert!(!outside.path().join("escape.bin").exists());
        assert!(!outside.path().join("sub").exists());

        // unlink the junction as a link: the target stays intact
        fs::remove_dir(&link).unwrap();
        assert!(!link.exists());
        assert!(outside.path().is_dir());
    }
}
