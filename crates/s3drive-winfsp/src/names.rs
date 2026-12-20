//! Names: `U16CStr` from WinFsp to the namespace's logical paths.
//!
//! this module owns the translation and only the translation. the rules for a
//! name (forbidden characters, trailing dots and spaces, device names, segment
//! and path limits, `..`) already live in `s3drive-namespace`, so nothing here
//! invents a second, subtly different validator: convert the UTF-16 buffer,
//! hand the path to the namespace, and map the typed error through
//! [`crate::ntstatus`].
//!
//! the cases this has to get right, all of them testable without mounting:
//! leading separators, `/` and `\` in the same name, the empty root, trailing
//! separators, and the difference between a miss on the last segment and a miss
//! in the middle.
//!
//! three of those are decided here rather than in the validator:
//!
//! - a leading separator is the volume root, not part of the path, so exactly
//!   one is dropped (`\dir\file` -> `dir/file`). a second one survived, which
//!   means the application handed us a UNC name and the validator says so;
//! - a trailing separator is Windows for "this must be a directory", so it is
//!   dropped from the path and remembered as a flag ([`FsPath::directory_only`]);
//! - the bare root (`\`) is a directory by definition, with or without the
//!   trailing mark.

// the first caller is the open/create path in `dir`; nothing else in the crate
// references this module yet, and a dead-code error on a module whose tests all
// pass would be noise. drop this line when `dir` lands.
#![allow(dead_code)]

use s3drive_fs::FsError;
use s3drive_namespace::{IndexError, LogicalPath, ValidationError};
use winfsp::U16CStr;

use windows::Win32::Foundation::STATUS_OBJECT_NAME_INVALID;

use crate::ntstatus::{self, fsp};

/// A WinFsp name, translated for the namespace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct FsPath {
    /// The volume-relative path the index resolves.
    pub(crate) path: LogicalPath,
    /// The application ended the name with a separator, which on Windows means
    /// it insists on a directory.
    pub(crate) directory_only: bool,
}

impl FsPath {
    /// The path as the engine spells it (`/` separators, empty for the root).
    pub(crate) fn posix(&self) -> String {
        self.path.to_posix()
    }

    /// The last segment, `None` for the root.
    pub(crate) fn file_name(&self) -> Option<&str> {
        self.path.file_name()
    }

    /// The directory this path lives in. root for a single-segment path, `None`
    /// only for the root itself.
    pub(crate) fn parent(&self) -> Option<LogicalPath> {
        self.path.parent()
    }
}

/// Translate one WinFsp name into a volume-relative path.
///
/// # Errors
///
/// `STATUS_OBJECT_NAME_INVALID` for a buffer that is not valid UTF-16 and for
/// every rule the namespace enforces; see the module notes for which parts of
/// the spelling are absorbed here.
pub(crate) fn parse(name: &U16CStr) -> winfsp::Result<FsPath> {
    let raw = name.to_string().map_err(|_| invalid_name())?;
    let after_lead = raw
        .strip_prefix('\\')
        .or_else(|| raw.strip_prefix('/'))
        .unwrap_or(&raw);
    let body = after_lead.trim_end_matches(['\\', '/']);
    let path = LogicalPath::parse(body).map_err(validation)?;
    let trailing = body.len() != after_lead.len();
    // `\` is the root, and a root is a directory even though nothing was
    // stripped off it
    let bare_root_dir = after_lead.is_empty() && !raw.is_empty();
    Ok(FsPath {
        path,
        directory_only: trailing || bare_root_dir,
    })
}

/// A bare child name, converted but not validated.
///
/// this is for the directory marker, which the listing itself produced: it can
/// be `.`, `..` or a name that was valid when it was written, and the resume
/// scan compares it as text rather than resolving it.
///
/// # Errors
///
/// `STATUS_OBJECT_NAME_INVALID` for a buffer that is not valid UTF-16.
pub(crate) fn marker_name(name: &U16CStr) -> winfsp::Result<String> {
    name.to_string().map_err(|_| invalid_name())
}

/// One segment of a path that is already known to be good: no leading or
/// trailing separator games, just the name.
///
/// # Errors
///
/// `STATUS_OBJECT_NAME_INVALID` for a buffer that is not valid UTF-16 or a name
/// the namespace refuses.
pub(crate) fn segment(name: &U16CStr) -> winfsp::Result<String> {
    let raw = name.to_string().map_err(|_| invalid_name())?;
    s3drive_namespace::validate_segment(&raw)
        .map(str::to_owned)
        .map_err(validation)
}

/// Everything an unusable name looks like to an application.
fn invalid_name() -> winfsp::FspError {
    tracing::debug!("name is not valid utf-16");
    fsp(STATUS_OBJECT_NAME_INVALID)
}

/// A validation failure as the status Windows reports for it.
fn validation(error: ValidationError) -> winfsp::FspError {
    tracing::debug!(error = %error, "name refused by the namespace rules");
    fsp(ntstatus::status_for(&FsError::Index(
        IndexError::Validation(error),
    )))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use winfsp::U16CString;

    use super::*;

    fn name(text: &str) -> U16CString {
        U16CString::from_str(text).expect("test names are valid utf-16")
    }

    fn status(text: &str) -> i32 {
        parse(name(text).as_ucstr())
            .expect_err("this name should be refused")
            .to_ntstatus()
    }

    #[test]
    fn the_root_is_a_directory_and_has_no_segments() {
        let root = parse(name("\\").as_ucstr()).unwrap();
        assert!(root.path.is_root());
        assert!(root.directory_only);
        assert_eq!(root.posix(), "");
        assert_eq!(root.file_name(), None);

        // the empty name is the root too; nothing promised a directory
        let empty = parse(name("").as_ucstr()).unwrap();
        assert!(empty.path.is_root());
        assert!(!empty.directory_only);
    }

    #[test]
    fn the_leading_separator_is_the_volume_root() {
        let path = parse(name("\\dir\\file.txt").as_ucstr()).unwrap();
        assert_eq!(path.posix(), "dir/file.txt");
        assert_eq!(path.path.segments(), &["dir", "file.txt"]);
        assert!(!path.directory_only);

        let forward = parse(name("/dir/file.txt").as_ucstr()).unwrap();
        assert_eq!(forward, path);
    }

    #[test]
    fn both_separators_work_in_the_same_name() {
        let path = parse(name("\\dir/sub\\file.txt").as_ucstr()).unwrap();
        assert_eq!(path.posix(), "dir/sub/file.txt");
        assert_eq!(path.parent().unwrap().to_posix(), "dir/sub");
        assert_eq!(path.file_name(), Some("file.txt"));
    }

    #[test]
    fn a_trailing_separator_means_must_be_a_directory() {
        let path = parse(name("\\dir\\sub\\").as_ucstr()).unwrap();
        assert_eq!(path.posix(), "dir/sub");
        assert!(path.directory_only);

        let forward = parse(name("dir/sub/").as_ucstr()).unwrap();
        assert_eq!(forward, path);
    }

    #[test]
    fn parent_traversal_is_refused_not_resolved() {
        assert_eq!(status("\\.."), STATUS_OBJECT_NAME_INVALID.0);
        assert_eq!(status("\\a\\..\\b"), STATUS_OBJECT_NAME_INVALID.0);
        assert_eq!(status("a/../b"), STATUS_OBJECT_NAME_INVALID.0);
        // `.` is a directory component the driver resolves itself, never a name
        assert_eq!(status("\\a\\.\\b"), STATUS_OBJECT_NAME_INVALID.0);
        // a legal hidden file, on the other hand, is just a name
        assert!(parse(name("\\.gitignore").as_ucstr()).is_ok());
    }

    #[test]
    fn a_second_leading_separator_is_a_unc_path() {
        assert_eq!(
            status("\\\\server\\share\\file"),
            STATUS_OBJECT_NAME_INVALID.0
        );
        assert_eq!(status("C:\\file"), STATUS_OBJECT_NAME_INVALID.0);
        assert_eq!(status("C:file"), STATUS_OBJECT_NAME_INVALID.0);
    }

    #[test]
    fn windows_name_rules_come_from_the_namespace() {
        assert_eq!(status("a?b"), STATUS_OBJECT_NAME_INVALID.0);
        assert_eq!(status("a\"b"), STATUS_OBJECT_NAME_INVALID.0);
        assert_eq!(status("trailing."), STATUS_OBJECT_NAME_INVALID.0);
        assert_eq!(status("trailing "), STATUS_OBJECT_NAME_INVALID.0);
        assert_eq!(status("CON"), STATUS_OBJECT_NAME_INVALID.0);
        assert_eq!(status("aux.log"), STATUS_OBJECT_NAME_INVALID.0);
        assert_eq!(status("control\u{1}"), STATUS_OBJECT_NAME_INVALID.0);
        assert_eq!(status("a//b"), STATUS_OBJECT_NAME_INVALID.0);
    }

    #[test]
    fn length_limits_are_the_namespaces_and_not_a_second_copy() {
        let long_segment = "a".repeat(s3drive_namespace::MAX_SEGMENT_CHARS + 1);
        assert_eq!(status(&long_segment), STATUS_OBJECT_NAME_INVALID.0);
        let at_limit = "a".repeat(s3drive_namespace::MAX_SEGMENT_CHARS);
        assert_eq!(
            parse(name(&at_limit).as_ucstr()).unwrap().file_name(),
            Some(at_limit.as_str())
        );
        // 33k characters is past the long-path ceiling the namespace accepts
        let long_path = vec!["dir"; 11_000].join("/");
        assert_eq!(status(&long_path), STATUS_OBJECT_NAME_INVALID.0);
    }

    #[test]
    fn names_are_stored_exactly_as_typed() {
        let path = parse(name("\\Документы\\Ümlaut 文件.txt").as_ucstr()).unwrap();
        assert_eq!(path.path.segments(), &["Документы", "Ümlaut 文件.txt"]);
        assert_eq!(path.posix(), "Документы/Ümlaut 文件.txt");
    }

    #[test]
    fn a_marker_name_is_not_re_validated() {
        // the listing hands these back as entries, so they must survive
        assert_eq!(marker_name(name("..").as_ucstr()).unwrap(), "..");
        assert_eq!(marker_name(name(".").as_ucstr()).unwrap(), ".");
        assert_eq!(
            marker_name(name("weird \" name").as_ucstr()).unwrap(),
            "weird \" name"
        );
    }

    #[test]
    fn a_single_segment_is_validated_on_its_own() {
        assert_eq!(segment(name("main.rs").as_ucstr()).unwrap(), "main.rs");
        assert_eq!(
            segment(name("..").as_ucstr()).unwrap_err().to_ntstatus(),
            STATUS_OBJECT_NAME_INVALID.0
        );
        assert_eq!(
            segment(name("a/b").as_ucstr()).unwrap_err().to_ntstatus(),
            STATUS_OBJECT_NAME_INVALID.0
        );
    }
}
