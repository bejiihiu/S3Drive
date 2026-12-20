//! Swapping the installed binary.
//!
//! `ReplaceFileW` is the only primitive that does the three things an update
//! needs in one call: atomic swap, immediate backup, and the target's ACLs
//! carried over to the new file. While the service is stopped the file can
//! still be held open by a virus scanner, so the call is retried a few times
//! on the two codes that means — `ERROR_UNABLE_TO_REMOVE_REPLACED` and
//! `ERROR_SHARING_VIOLATION` — and not on access-denied, which is an elevation
//! problem and retrying would only hide it.

use std::path::Path;
use std::sync::Arc;

use crate::error::UpdateError;

/// `ReplaceFileW` could not remove the replaced file. Documented cause: a
/// handle held by another process, typically a scanner.
pub const ERROR_UNABLE_TO_REMOVE_REPLACED: u32 = 1175;
/// Another process holds the file open without delete sharing.
pub const ERROR_SHARING_VIOLATION: u32 = 32;

pub fn is_retryable(code: u32) -> bool {
    code == ERROR_UNABLE_TO_REMOVE_REPLACED || code == ERROR_SHARING_VIOLATION
}

pub trait FileReplacer: Send + Sync {
    /// Replace `target` with `source`, leaving the old file at `backup`.
    fn replace(&self, target: &Path, source: &Path, backup: &Path) -> Result<(), UpdateError>;

    /// Put `backup` back as `target`, discarding the failed attempt.
    fn restore(&self, target: &Path, backup: &Path) -> Result<(), UpdateError>;
}

impl<T: FileReplacer + ?Sized> FileReplacer for Arc<T> {
    fn replace(&self, target: &Path, source: &Path, backup: &Path) -> Result<(), UpdateError> {
        (**self).replace(target, source, backup)
    }

    fn restore(&self, target: &Path, backup: &Path) -> Result<(), UpdateError> {
        (**self).restore(target, backup)
    }
}

#[cfg(windows)]
mod win32 {
    use std::os::windows::ffi::OsStrExt;
    use std::path::{Path, PathBuf};

    use windows::Win32::Storage::FileSystem::{REPLACEFILE_WRITE_THROUGH, ReplaceFileW};
    use windows::core::PCWSTR;

    use super::{FileReplacer, is_retryable};
    use crate::error::UpdateError;

    /// `ReplaceFileW` behind retries.
    pub struct WindowsReplacer {
        attempts: u32,
        delay: std::time::Duration,
    }

    impl WindowsReplacer {
        pub fn new() -> Self {
            Self {
                attempts: 5,
                delay: std::time::Duration::from_millis(200),
            }
        }

        #[cfg(test)]
        fn with_backoff(attempts: u32, delay: std::time::Duration) -> Self {
            Self { attempts, delay }
        }
    }

    impl Default for WindowsReplacer {
        fn default() -> Self {
            Self::new()
        }
    }

    impl FileReplacer for WindowsReplacer {
        fn replace(&self, target: &Path, source: &Path, backup: &Path) -> Result<(), UpdateError> {
            // a stale .prev from an earlier run would make the call ambiguous
            if backup.exists() {
                std::fs::remove_file(backup).map_err(|error| {
                    UpdateError::io("could not clear the old backup", backup, error)
                })?;
            }
            self.call(target, source, Some(backup))
        }

        fn restore(&self, target: &Path, backup: &Path) -> Result<(), UpdateError> {
            self.call(target, backup, None)
        }
    }

    impl WindowsReplacer {
        fn call(
            &self,
            target: &Path,
            source: &Path,
            backup: Option<&Path>,
        ) -> Result<(), UpdateError> {
            let target_wide = wide(target);
            let source_wide = wide(source);
            let backup_wide = backup.map(wide);
            let backup_ptr = match &backup_wide {
                Some(wide) => PCWSTR(wide.as_ptr()),
                None => PCWSTR::null(),
            };

            let mut attempt = 0;
            loop {
                // SAFETY: every pointer comes from a NUL-terminated Vec<u16>
                // that outlives the call; the flags are a plain bit set and
                // both reserved pointers are null, which is what the API asks
                // for.
                #[allow(unsafe_code)]
                let outcome = unsafe {
                    ReplaceFileW(
                        PCWSTR(target_wide.as_ptr()),
                        PCWSTR(source_wide.as_ptr()),
                        backup_ptr,
                        REPLACEFILE_WRITE_THROUGH,
                        None,
                        None,
                    )
                };
                match outcome {
                    Ok(()) => return Ok(()),
                    Err(error) => {
                        let code = win32_code(&error);
                        if is_retryable(code) && attempt < self.attempts {
                            attempt += 1;
                            tracing::warn!(
                                target = %target.display(),
                                code,
                                attempt,
                                "the file is still held; retrying the replacement"
                            );
                            std::thread::sleep(self.delay);
                            continue;
                        }
                        if backup.is_none() {
                            tracing::error!(
                                backup = %source.display(),
                                code,
                                "restoring the previous binary failed"
                            );
                        }
                        return Err(UpdateError::Replace {
                            path: target.to_path_buf(),
                            code,
                        });
                    }
                }
            }
        }
    }

    /// The Win32 code inside a `windows::core::Error`. Non-Win32 errors come
    /// out as something that will not match a retry code, which is what we
    /// want.
    fn win32_code(error: &windows::core::Error) -> u32 {
        (error.code().0 as u32) & 0xffff
    }

    fn wide(path: &Path) -> Vec<u16> {
        path.as_os_str().encode_wide().chain([0]).collect()
    }

    /// Exposed for the caller that wants the backup name.
    pub fn backup_name(target: &Path) -> PathBuf {
        let mut name = target.file_name().unwrap_or_default().to_os_string();
        name.push(".prev");
        target.with_file_name(name)
    }

    #[cfg(test)]
    mod tests {
        #![allow(clippy::unwrap_used)]

        use super::*;

        fn temp_dir(name: &str) -> PathBuf {
            let dir = std::env::temp_dir().join(format!("s3drive-updater-replace-{name}"));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            dir
        }

        #[test]
        fn a_replace_swaps_the_target_and_keeps_the_old_bytes_as_the_backup() {
            let dir = temp_dir("swap");
            let target = dir.join("s3drive.exe");
            let source = dir.join("s3drive.exe.staged");
            std::fs::write(&target, b"old binary").unwrap();
            std::fs::write(&source, b"new binary").unwrap();
            let backup = backup_name(&target);

            WindowsReplacer::with_backoff(0, std::time::Duration::ZERO)
                .replace(&target, &source, &backup)
                .unwrap();

            assert_eq!(std::fs::read(&target).unwrap(), b"new binary");
            assert_eq!(std::fs::read(&backup).unwrap(), b"old binary");
            assert!(!source.exists(), "the staged file is consumed by the swap");
            let _ = std::fs::remove_dir_all(&dir);
        }

        #[test]
        fn a_restore_puts_the_backup_back() {
            let dir = temp_dir("restore");
            let target = dir.join("s3drive.exe");
            let source = dir.join("s3drive.exe.staged");
            std::fs::write(&target, b"old binary").unwrap();
            std::fs::write(&source, b"new binary").unwrap();
            let backup = backup_name(&target);
            let replacer = WindowsReplacer::with_backoff(0, std::time::Duration::ZERO);

            replacer.replace(&target, &source, &backup).unwrap();
            replacer.restore(&target, &backup).unwrap();

            assert_eq!(std::fs::read(&target).unwrap(), b"old binary");
            assert!(!backup.exists(), "the backup is consumed by the restore");
            let _ = std::fs::remove_dir_all(&dir);
        }

        #[test]
        fn a_second_replace_reuses_the_backup_slot() {
            let dir = temp_dir("again");
            let target = dir.join("s3drive.exe");
            let first = dir.join("first.exe");
            let second = dir.join("second.exe");
            std::fs::write(&target, b"v1").unwrap();
            std::fs::write(&first, b"v2").unwrap();
            std::fs::write(&second, b"v3").unwrap();
            let backup = backup_name(&target);
            let replacer = WindowsReplacer::with_backoff(0, std::time::Duration::ZERO);

            replacer.replace(&target, &first, &backup).unwrap();
            replacer.replace(&target, &second, &backup).unwrap();

            assert_eq!(std::fs::read(&target).unwrap(), b"v3");
            assert_eq!(std::fs::read(&backup).unwrap(), b"v2");
            let _ = std::fs::remove_dir_all(&dir);
        }

        #[test]
        fn replacing_a_missing_target_reports_a_windows_code() {
            let dir = temp_dir("missing");
            let target = dir.join("gone.exe");
            let source = dir.join("staged.exe");
            std::fs::write(&source, b"new").unwrap();
            let backup = backup_name(&target);

            let error = WindowsReplacer::with_backoff(0, std::time::Duration::ZERO)
                .replace(&target, &source, &backup)
                .unwrap_err();
            assert!(matches!(error, UpdateError::Replace { .. }), "{error}");
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}

#[cfg(windows)]
pub use win32::{WindowsReplacer, backup_name};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_two_antivirus_codes_are_retried_and_access_denied_is_not() {
        assert!(is_retryable(ERROR_UNABLE_TO_REMOVE_REPLACED));
        assert!(is_retryable(ERROR_SHARING_VIOLATION));
        assert!(!is_retryable(5), "access denied is an elevation problem");
        assert!(!is_retryable(0));
    }
}
