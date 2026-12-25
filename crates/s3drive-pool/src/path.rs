//! Pool-relative paths and prefixes.
//!
//! One normalizer for member prefixes, placement rule paths and replication
//! rule paths, so "does this rule apply" and "what does this member prefix"
//! look like cannot disagree between the CLI, the rebalancer and the store.
//!
//! A prefix is relative to the pool root, has no leading slash, no `.`/`..`
//! segments, no backslash and no control characters, and always ends with `/`
//! once normalized. The empty prefix means the pool root.

use thiserror::Error;

/// The prefix the pool owns. Keys under it are control objects — the exclusive
/// lock, catalog records, the journal — and never follow placement policy.
pub const DEFAULT_RESERVED_PREFIX: &str = ".s3drive/";

/// Longest accepted path or prefix, in bytes.
pub const MAX_PATH_LEN: usize = 1024;

/// Why a path or prefix was refused.
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error, PartialEq, Eq)]
pub enum PathError {
    #[error("path is {len} bytes, the limit is {max}")]
    TooLong { len: usize, max: usize },
    #[error("path contains a control character: {path:?}")]
    ControlChar { path: String },
    #[error("path contains a backslash, which is a Windows separator, not a key: {path:?}")]
    Backslash { path: String },
    #[error("path must be pool-relative, so it cannot start with '/': {path:?}")]
    LeadingSlash { path: String },
    #[error("path has a '..' segment: {path:?}")]
    DotDot { path: String },
    #[error("path has an empty or '.' segment: {path:?}")]
    EmptySegment { path: String },
    #[error("path is not normalized, write {normalized:?} instead of {path:?}")]
    NotNormalized { path: String, normalized: String },
}

/// Put a prefix into the one accepted shape: no leading slash, no dot
/// segments, exactly one trailing slash.
///
/// This does not trim whitespace. A prefix that ends in a space is a different
/// key from one that does not, and silently "fixing" it would rename a path.
pub fn normalize_prefix(raw: &str) -> Result<String, PathError> {
    if raw.len() > MAX_PATH_LEN {
        return Err(PathError::TooLong {
            len: raw.len(),
            max: MAX_PATH_LEN,
        });
    }
    if raw.is_empty() {
        return Ok(String::new());
    }
    if raw.chars().any(char::is_control) {
        return Err(PathError::ControlChar {
            path: raw.to_owned(),
        });
    }
    if raw.contains('\\') {
        return Err(PathError::Backslash {
            path: raw.to_owned(),
        });
    }
    if raw.starts_with('/') {
        return Err(PathError::LeadingSlash {
            path: raw.to_owned(),
        });
    }
    let body = raw.trim_end_matches('/');
    if body.is_empty() {
        // only reachable for "/", which the leading-slash check already caught.
        return Err(PathError::LeadingSlash {
            path: raw.to_owned(),
        });
    }
    for segment in body.split('/') {
        if segment.is_empty() || segment == "." {
            return Err(PathError::EmptySegment {
                path: raw.to_owned(),
            });
        }
        if segment == ".." {
            return Err(PathError::DotDot {
                path: raw.to_owned(),
            });
        }
    }
    let mut normalized = String::with_capacity(body.len() + 1);
    normalized.push_str(body);
    normalized.push('/');
    Ok(normalized)
}

/// Whether `path` is already in the shape [`normalize_prefix`] produces.
pub fn is_normalized(path: &str) -> bool {
    path.is_empty() || normalize_prefix(path).is_ok_and(|normalized| normalized == path)
}

/// Whether `path` sits under `prefix`. The empty prefix is the whole pool.
///
/// Both sides are expected to be normalized, so a segment boundary is implied
/// by the trailing slash: `projects/` does not match `projectsx/file`.
pub fn path_is_under(path: &str, prefix: &str) -> bool {
    prefix.is_empty() || path.starts_with(prefix)
}

/// Why a rule list was refused. Rule lists are judged as a whole because a
/// duplicate path is ambiguous, not "last one wins".
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error, PartialEq, Eq)]
pub enum RuleListError {
    #[error(transparent)]
    Path(#[from] PathError),
    #[error("two rules name the same path {path:?}")]
    Duplicate { path: String },
}

/// Validate the paths of one rule table: each normalized, none repeated.
///
/// Order is not policed. Precedence is decided by the longest matching prefix,
/// so a sorted table is a style choice, not a correctness requirement.
pub fn validate_rule_paths<'a, I>(paths: I) -> Result<(), RuleListError>
where
    I: IntoIterator<Item = &'a str>,
{
    let mut seen: Vec<String> = Vec::new();
    for path in paths {
        let normalized = normalize_prefix(path)?;
        if normalized != path {
            return Err(RuleListError::Path(PathError::NotNormalized {
                path: path.to_owned(),
                normalized,
            }));
        }
        if seen.iter().any(|earlier| earlier == path) {
            return Err(RuleListError::Duplicate {
                path: path.to_owned(),
            });
        }
        seen.push(path.to_owned());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn normalizes_to_one_trailing_slash() {
        assert_eq!(normalize_prefix("projects").unwrap(), "projects/");
        assert_eq!(normalize_prefix("projects/").unwrap(), "projects/");
        assert_eq!(normalize_prefix("a/b/c").unwrap(), "a/b/c/");
        assert_eq!(normalize_prefix("").unwrap(), "");
    }

    #[test]
    fn refuses_the_shapes_matching_cannot_survive() {
        assert_eq!(
            normalize_prefix("/projects"),
            Err(PathError::LeadingSlash {
                path: "/projects".into()
            })
        );
        assert_eq!(
            normalize_prefix("a/../b"),
            Err(PathError::DotDot {
                path: "a/../b".into()
            })
        );
        assert_eq!(
            normalize_prefix("a//b"),
            Err(PathError::EmptySegment {
                path: "a//b".into()
            })
        );
        assert_eq!(
            normalize_prefix("a/./b"),
            Err(PathError::EmptySegment {
                path: "a/./b".into()
            })
        );
        assert_eq!(
            normalize_prefix("a\\b"),
            Err(PathError::Backslash {
                path: "a\\b".into()
            })
        );
        assert!(matches!(
            normalize_prefix("a\u{7}b"),
            Err(PathError::ControlChar { .. })
        ));
        assert!(matches!(
            normalize_prefix(&"a".repeat(MAX_PATH_LEN + 1)),
            Err(PathError::TooLong { .. })
        ));
    }

    #[test]
    fn never_trims_whitespace_out_of_a_key() {
        assert!(!is_normalized("archive/ "));
        assert!(is_normalized("my archive/"));
    }

    #[test]
    fn matching_respects_segment_boundaries() {
        assert!(path_is_under("projects/game/main.rs", "projects/"));
        assert!(!path_is_under("projectsx/game", "projects/"));
        assert!(path_is_under("anything", ""));
        assert!(!path_is_under("projects/x", "projects/game/"));
    }

    #[test]
    fn rule_paths_are_checked_as_a_table() {
        assert!(validate_rule_paths(["archive/", "projects/"]).is_ok());
        assert_eq!(
            validate_rule_paths(["projects", "archive/"]),
            Err(RuleListError::Path(PathError::NotNormalized {
                path: "projects".into(),
                normalized: "projects/".into(),
            }))
        );
        assert_eq!(
            validate_rule_paths(["archive/", "archive/"]),
            Err(RuleListError::Duplicate {
                path: "archive/".into()
            })
        );
    }
}
