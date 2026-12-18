//! Windows-safe names and volume-relative logical paths.
//!
//! A logical path is what the user sees on the mounted volume: segments
//! joined by `/` (S3-style) when rendered, validated against every Win32
//! rule that would otherwise blow up later in some random app. Validation
//! never "fixes" a name — [`validate_segment`] either hands the exact input
//! back or explains why it is unusable, with a typed error.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::error::ValidationError;

/// Maximum length of one path segment, in characters (NTFS component limit).
pub const MAX_SEGMENT_CHARS: usize = 255;

/// Maximum length of a whole relative path, in characters.
///
/// this is the Win32 "long path" ceiling (what `\\?\`-prefixed paths and
/// long-path-aware processes accept), *not* the legacy 260-char MAX_PATH.
/// a plain Win32 caller without long-path awareness will still refuse paths
/// past ~260 chars — that is the adapter layer's problem to surface, the
/// namespace layer must not silently truncate deep S3 trees.
pub const MAX_PATH_CHARS: usize = 32_767;

/// Characters Windows forbids inside a single name (separators included:
/// they cannot appear inside a segment by definition).
const INVALID_CHARS: &[char] = &['<', '>', ':', '"', '|', '?', '*', '/', '\\'];

/// Is this character a control character that may not appear in a name?
fn is_control(c: char) -> bool {
    (c as u32) < 0x20 || c == '\u{7f}'
}

/// Is the stem (everything before the first `.`) a reserved device name?
///
/// windows reserves these even with extensions: `CON.txt` still means the
/// console device. comparison is ASCII case-insensitive, like windows.
pub fn is_reserved_device_name(segment: &str) -> bool {
    let stem = segment.split('.').next().unwrap_or(segment);
    let upper = stem.to_ascii_uppercase();
    matches!(
        upper.as_str(),
        "CON"
            | "PRN"
            | "AUX"
            | "NUL"
            | "COM1"
            | "COM2"
            | "COM3"
            | "COM4"
            | "COM5"
            | "COM6"
            | "COM7"
            | "COM8"
            | "COM9"
            | "LPT1"
            | "LPT2"
            | "LPT3"
            | "LPT4"
            | "LPT5"
            | "LPT6"
            | "LPT7"
            | "LPT8"
            | "LPT9"
    )
}

/// Validate one path segment (a single file or directory name).
///
/// returns the input unchanged on success — case, spaces inside the name,
/// leading dots (hidden files) all survive. leading spaces are legal on
/// NTFS too; only *trailing* dots/spaces are rejected.
///
/// # Errors
///
/// [`ValidationError`] describing the first problem found, in this order:
/// empty, `.`/`..`, too long, control character, invalid character,
/// trailing dot/space, reserved device name.
pub fn validate_segment(segment: &str) -> Result<&str, ValidationError> {
    if segment.is_empty() {
        return Err(ValidationError::EmptySegment);
    }
    if segment == "." {
        return Err(ValidationError::DotSegment {
            segment: segment.to_owned(),
        });
    }
    if segment == ".." {
        return Err(ValidationError::ParentTraversal {
            segment: segment.to_owned(),
        });
    }
    let len = segment.chars().count();
    if len > MAX_SEGMENT_CHARS {
        return Err(ValidationError::SegmentTooLong {
            len,
            max: MAX_SEGMENT_CHARS,
        });
    }
    for c in segment.chars() {
        if is_control(c) {
            return Err(ValidationError::ControlCharacter {
                segment: segment.to_owned(),
                codepoint: c as u32,
            });
        }
        if INVALID_CHARS.contains(&c) {
            return Err(ValidationError::InvalidCharacter {
                segment: segment.to_owned(),
                character: c,
            });
        }
    }
    if let Some(last @ ('.' | ' ')) = segment.chars().last() {
        return Err(ValidationError::TrailingCharacter {
            segment: segment.to_owned(),
            character: last,
        });
    }
    if is_reserved_device_name(segment) {
        return Err(ValidationError::ReservedDeviceName {
            segment: segment.to_owned(),
        });
    }
    Ok(segment)
}

/// A validated, volume-relative path: `projects/game/src/main.rs` as segments.
///
/// the empty path is the volume root. rendering uses `/`; parsing accepts
/// both `/` and `\` separators (WinFsp happily hands us backslashes).
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct LogicalPath {
    segments: Vec<String>,
}

impl LogicalPath {
    /// The volume root (no segments).
    #[must_use]
    pub fn root() -> Self {
        Self {
            segments: Vec::new(),
        }
    }

    /// Parse a volume-relative path string.
    ///
    /// both `/` and `\` act as separators. this is strict on purpose:
    /// absolute inputs (`/a`, `\a`, `C:\a`, `C:a`, UNC), empty segments
    /// (`a//b`, trailing separators), `.` and `..` segments are all errors,
    /// never silently normalized away. the empty string parses to the root.
    ///
    /// # Errors
    ///
    /// [`ValidationError`] for any of the problems listed above, or when the
    /// total length exceeds [`MAX_PATH_CHARS`].
    pub fn parse(input: &str) -> Result<Self, ValidationError> {
        if is_absolute(input) {
            return Err(ValidationError::AbsolutePath {
                path: input.to_owned(),
            });
        }
        if input.is_empty() {
            return Ok(Self::root());
        }
        let raw: Vec<&str> = input.split(['/', '\\']).collect();
        let mut segments = Vec::with_capacity(raw.len());
        for seg in raw {
            segments.push(validate_segment(seg)?.to_owned());
        }
        check_total_length(&segments)?;
        Ok(Self { segments })
    }

    /// Like [`LogicalPath::parse`], but the root path is an error.
    ///
    /// # Errors
    ///
    /// [`ValidationError::EmptyPath`] for `""`, otherwise as [`LogicalPath::parse`].
    pub fn parse_nonempty(input: &str) -> Result<Self, ValidationError> {
        let path = Self::parse(input)?;
        if path.is_root() {
            return Err(ValidationError::EmptyPath);
        }
        Ok(path)
    }

    /// Build a path from already-split segments, validating each one.
    ///
    /// # Errors
    ///
    /// [`ValidationError`] if any segment fails [`validate_segment`], or the
    /// joined path exceeds [`MAX_PATH_CHARS`].
    pub fn from_segments(segments: Vec<String>) -> Result<Self, ValidationError> {
        for seg in &segments {
            validate_segment(seg)?;
        }
        check_total_length(&segments)?;
        Ok(Self { segments })
    }

    /// The segments, in order, case preserved exactly as given.
    #[must_use]
    pub fn segments(&self) -> &[String] {
        &self.segments
    }

    /// True for the volume root.
    #[must_use]
    pub fn is_root(&self) -> bool {
        self.segments.is_empty()
    }

    /// Number of segments (0 for the root).
    #[must_use]
    pub fn len(&self) -> usize {
        self.segments.len()
    }

    /// True for the volume root (same as [`LogicalPath::is_root`]).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.segments.is_empty()
    }

    /// The last segment, if any.
    #[must_use]
    pub fn file_name(&self) -> Option<&str> {
        self.segments.last().map(String::as_str)
    }

    /// The parent path: `None` for the root, the root for single-segment paths.
    #[must_use]
    pub fn parent(&self) -> Option<LogicalPath> {
        if self.segments.is_empty() {
            None
        } else {
            Some(LogicalPath {
                segments: self.segments[..self.segments.len() - 1].to_vec(),
            })
        }
    }

    /// Append one validated segment.
    ///
    /// # Errors
    ///
    /// [`ValidationError`] if the segment is invalid or the result would
    /// exceed [`MAX_PATH_CHARS`].
    pub fn join(&self, segment: &str) -> Result<Self, ValidationError> {
        validate_segment(segment)?;
        let mut segments = self.segments.clone();
        segments.push(segment.to_owned());
        check_total_length(&segments)?;
        Ok(Self { segments })
    }

    /// Render with `/` separators (the S3 key flavour). root renders empty.
    #[must_use]
    pub fn to_posix(&self) -> String {
        self.segments.join("/")
    }

    /// Render with `\` separators (the Win32 flavour). root renders empty.
    #[must_use]
    pub fn to_windows(&self) -> String {
        self.segments.join("\\")
    }
}

impl fmt::Display for LogicalPath {
    /// Same as [`LogicalPath::to_posix`].
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_posix())
    }
}

impl FromStr for LogicalPath {
    type Err = ValidationError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

fn check_total_length(segments: &[String]) -> Result<(), ValidationError> {
    if segments.is_empty() {
        return Ok(());
    }
    let len: usize = segments.iter().map(|s| s.chars().count()).sum::<usize>() + segments.len() - 1;
    if len > MAX_PATH_CHARS {
        return Err(ValidationError::PathTooLong {
            len,
            max: MAX_PATH_CHARS,
        });
    }
    Ok(())
}

fn is_absolute(input: &str) -> bool {
    // /a, \a, \\server\share, \\?\C:\... — anything starting with a separator
    if input.starts_with('/') || input.starts_with('\\') {
        return true;
    }
    // C:\, C:/, C:relative — a drive letter followed by ':' is absolute-ish
    // (drive-relative paths are definitely not volume-relative).
    let bytes = input.as_bytes();
    bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':'
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_segments_pass_unchanged() {
        for ok in [
            "main.rs",
            "Cargo.toml",
            ".hidden",
            "my file name.txt",
            " leading-space-ok",
            "CONSOLE",
            "COM10",
            "LPT0",
            "ümläut-文件.txt",
            "a.b.c.d",
        ] {
            assert_eq!(validate_segment(ok), Ok(ok), "{ok:?}");
        }
    }

    #[test]
    fn reserved_names_fail_with_or_without_extension() {
        for bad in [
            "CON", "con", "Con.txt", "PRN", "aux.log", "NUL", "COM1", "com9.txt", "LPT1",
            "lpt9.dat",
        ] {
            assert!(
                matches!(
                    validate_segment(bad),
                    Err(ValidationError::ReservedDeviceName { .. })
                ),
                "{bad:?} should be reserved"
            );
            assert!(is_reserved_device_name(bad), "{bad:?}");
        }
        for ok in ["COM10", "COM0", "CONSOLE", "auxiliary", "null.txt", "mycon"] {
            assert!(validate_segment(ok).is_ok(), "{ok:?}");
        }
    }
}
