//! Sourcing and copying the WinFsp runtime DLL.
//!
//! The mount host imports `winfsp-x64.dll` at load time on the gnu toolchain
//! (no delay-load), so `s3drive.exe` does not even start unless Windows finds
//! the DLL. The application directory is searched before PATH, so setup copies
//! the DLL next to `bin\s3drive.exe` and the volume starts with the rest of the
//! exe whatever PATH holds.
//!
//! Only the DLL travels: `winfsp-x64.dll` imports nothing but OS libraries
//! (KERNEL32, USER32, ADVAPI32, SHELL32, ole32, credui, NETAPI32, RPCRT4,
//! Secur32, VERSION, WLDAP32), and the driver plus its service stay where the
//! WinFsp MSI put them.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};

use crate::error::InstallerError;
use crate::fsutil;
use crate::layout::Layout;

/// File name of the WinFsp runtime DLL the mount host imports.
pub const RUNTIME_DLL_NAME: &str = "winfsp-x64.dll";

/// Where the WinFsp runtime DLL may live. Injected so a test never looks at
/// the machine's real WinFsp installation.
pub trait WinFspLocator: Send + Sync {
    /// The runtime DLL path, or `None` when no WinFsp runtime is installed.
    fn locate(&self) -> Option<PathBuf>;
}

/// The real machine: the two default WinFsp install folders, then PATH.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemWinFsp;

impl WinFspLocator for SystemWinFsp {
    fn locate(&self) -> Option<PathBuf> {
        find_runtime(
            std::env::var_os("ProgramFiles(x86)").as_deref(),
            std::env::var_os("ProgramFiles").as_deref(),
            std::env::var_os("PATH").as_deref(),
        )
    }
}

/// Where to look, in order: `%ProgramFiles(x86)%\WinFsp\bin\winfsp-x64.dll`,
/// `%ProgramFiles%\WinFsp\bin\winfsp-x64.dll`, then every PATH entry. Pure so
/// the order can be tested without the host's environment.
pub fn find_runtime(
    program_files_x86: Option<&OsStr>,
    program_files: Option<&OsStr>,
    path: Option<&OsStr>,
) -> Option<PathBuf> {
    for root in [program_files_x86, program_files].into_iter().flatten() {
        let candidate = PathBuf::from(root)
            .join("WinFsp")
            .join("bin")
            .join(RUNTIME_DLL_NAME);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    let path = path?;
    std::env::split_paths(path)
        .map(|dir| dir.join(RUNTIME_DLL_NAME))
        .find(|candidate| candidate.is_file())
}

/// What [`sync`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Placement {
    /// The runtime DLL was copied into `bin\`.
    Copied { source: PathBuf, target: PathBuf },
    /// `bin\` already held the same bytes.
    Already { target: PathBuf },
}

/// Copy the WinFsp runtime DLL next to the installed binary.
///
/// A machine with no WinFsp runtime is [`InstallerError::WinFspRuntimeMissing`]:
/// leaving `bin\` without the DLL would install a binary that cannot start.
pub fn sync(layout: &Layout, locator: &dyn WinFspLocator) -> Result<Placement, InstallerError> {
    let source = locator
        .locate()
        .filter(|path| path.is_file())
        .ok_or(InstallerError::WinFspRuntimeMissing)?;
    let target = layout.winfsp_dll();
    if already_copied(&source, &target) {
        return Ok(Placement::Already { target });
    }
    fsutil::copy_named(&source, &target, "could not read the WinFsp runtime")?;
    Ok(Placement::Copied { source, target })
}

/// Same bytes in the target means there is nothing to do, and saves a rename
/// over a DLL a running mount may have loaded.
fn already_copied(source: &Path, target: &Path) -> bool {
    match (std::fs::read(source), std::fs::read(target)) {
        (Ok(source), Ok(target)) => source == target,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn put(dir: &Path) -> PathBuf {
        std::fs::create_dir_all(dir).unwrap();
        let path = dir.join(RUNTIME_DLL_NAME);
        std::fs::write(&path, b"dll").unwrap();
        path
    }

    #[test]
    fn lookup_prefers_x86_then_64bit_then_path() {
        let dir = s3drive_testkit::TestDir::new("winfsp-lookup");
        let x86 = dir.join("x86");
        let pf = dir.join("pf");
        let path_bin = dir.join("pathbin");
        let x86_dll = put(&x86.join("WinFsp").join("bin"));
        let pf_dll = put(&pf.join("WinFsp").join("bin"));
        let path_dll = put(&path_bin);
        let joined = std::env::join_paths([&path_bin]).unwrap();
        let x86_missing = pf.join("missing");

        assert_eq!(
            find_runtime(
                Some(x86.as_os_str()),
                Some(pf.as_os_str()),
                Some(joined.as_os_str())
            ),
            Some(x86_dll)
        );
        assert_eq!(
            find_runtime(
                Some(x86_missing.as_os_str()),
                Some(pf.as_os_str()),
                Some(joined.as_os_str())
            ),
            Some(pf_dll)
        );
        assert_eq!(
            find_runtime(None, None, Some(joined.as_os_str())),
            Some(path_dll)
        );
        assert_eq!(find_runtime(None, None, None), None);
    }
}
