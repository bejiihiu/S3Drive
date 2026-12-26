//! File writes that either land whole or do not land at all.
//!
//! An installer that leaves half a config behind is worse than one that
//! refuses: the service would read the truncated file and fail in a way nobody
//! can trace back to setup. So every write here goes to a sibling `.tmp` and is
//! renamed over the target, which is atomic on NTFS for a same-directory move.

use std::path::{Path, PathBuf};

use crate::error::InstallerError;

/// Directory-local staging name, e.g. `config.toml.tmp`.
fn staging_path(target: &Path) -> PathBuf {
    let mut name = target.file_name().unwrap_or_default().to_os_string();
    name.push(".tmp");
    target.with_file_name(name)
}

pub fn write_atomic(target: &Path, bytes: &[u8]) -> Result<(), InstallerError> {
    let staging = staging_path(target);
    std::fs::write(&staging, bytes)
        .map_err(|e| InstallerError::io("could not write", &staging, e))?;
    std::fs::rename(&staging, target).map_err(|e| {
        let _ = std::fs::remove_file(&staging);
        InstallerError::io("could not replace", target, e)
    })
}

/// Copy a file the same way. `source` may be the destination itself, which is
/// what happens when setup runs from the installed location; that is a no-op.
pub fn copy_atomic(source: &Path, target: &Path) -> Result<bool, InstallerError> {
    copy_named(source, target, "could not read the source binary")
}

/// The same copy with the sentence a failed read reports, so a missing runtime
/// DLL does not call itself the source binary.
pub fn copy_named(source: &Path, target: &Path, read_action: &str) -> Result<bool, InstallerError> {
    if same_file(source, target) {
        return Ok(false);
    }
    let bytes = std::fs::read(source).map_err(|e| InstallerError::io(read_action, source, e))?;
    write_atomic(target, &bytes)?;
    Ok(true)
}

fn same_file(left: &Path, right: &Path) -> bool {
    match (left.canonicalize(), right.canonicalize()) {
        (Ok(left), Ok(right)) => left == right,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("s3drive-installer-fsutil-{name}"));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn a_write_leaves_no_staging_file_behind() {
        let dir = temp_dir("write");
        let target = dir.join("config.toml");
        write_atomic(&target, b"first").unwrap();
        write_atomic(&target, b"second").unwrap();
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "second");
        assert!(!dir.join("config.toml.tmp").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn copying_a_file_onto_itself_is_a_no_op() {
        let dir = temp_dir("self");
        let path = dir.join("s3drive.exe");
        std::fs::write(&path, b"binary").unwrap();
        assert!(!copy_atomic(&path, &path).unwrap());
        assert_eq!(std::fs::read(&path).unwrap(), b"binary");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn copying_lands_the_bytes_and_reports_the_change() {
        let dir = temp_dir("copy");
        let source = dir.join("a.exe");
        let target = dir.join("b.exe");
        std::fs::write(&source, b"binary").unwrap();
        assert!(copy_atomic(&source, &target).unwrap());
        assert_eq!(std::fs::read(&target).unwrap(), b"binary");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
