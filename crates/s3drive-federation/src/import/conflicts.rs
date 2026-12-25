//! Where a key lands: the two key shapes an import uses, and the rename chain.
//!
//! A key in the pool catalog is not the key a member stores. Nothing here talks to a
//! member or to sqlite: it is the pure arithmetic of *naming*, so the same function
//! decides the target in a dry run, in the real pass and in a test.
//!
//! ## Two shapes
//!
//! * **adopted** (`import --adopt`, `managed`): the member's key *is* the pool's key.
//!   The bytes stay where they are, so the catalog key and the physical key are the
//!   same string — which is exactly why an external rename of a member's key shows up
//!   as a missing object.
//! * **namespaced** (`attach`, and the loser of a conflict): the pool key is
//!   `foreign/<member>/<original>`, so a member's tree cannot collide with the pool's
//!   own keys or with another member's tree. The physical key stays the member's own
//!   key: a physical key is member-local, and the same object can be exposed at two
//!   pool keys without a byte moving.
//!
//! Copy mode is the one exception to "the physical key is the member's own key": it
//! writes the bytes to the *namespaced* key inside the member, because the whole
//! point of `--copy` is that the member's original key stops being the pool's copy.

use s3drive_catalog::federation::MAX_KEY_BYTES;
use s3drive_core::ObjectKey;
use s3drive_pool::MemberId;

/// The prefix a member's own tree is exposed under.
///
/// Deliberately not the pool's reserved prefix (`.s3drive/`): a reserved key never
/// follows the catalog and always resolves to the control member, so a namespaced
/// attach key written there would be routed to a bucket that does not hold it.
pub const IMPORT_NAMESPACE: &str = "foreign/";

/// How many names the rename policy tries before it gives up on a key.
///
/// Bounded on purpose: a `while` with no ceiling against a catalog that keeps saying
/// "taken" is a hang, and a hang in a command that holds a disk is worse than a
/// refusal.
pub const MAX_RENAME_ATTEMPTS: u32 = 1_000;

/// The prefix one member's attached tree lives under (`foreign/<member>/`).
#[must_use]
pub fn member_namespace(member: &MemberId) -> String {
    format!("{IMPORT_NAMESPACE}{}/", member.as_str())
}

/// The catalog key a member's `raw` key is exposed at.
///
/// Applied evenly, with one consequence worth knowing: a key that is *already* under the
/// member's namespace (`foreign/<member>/…`) resolves to
/// `foreign/<member>/foreign/<member>/…` when it conflicts, because the rule does not
/// special-case its own output. Refusing there would be a second rule with a second
/// reason; a doubled prefix is visible in the report and harmless.
#[must_use]
pub fn namespace_key(member: &MemberId, raw: &str) -> String {
    format!("{IMPORT_NAMESPACE}{}/{raw}", member.as_str())
}

/// The `attempt`-th name of a rename chain: `attempt == 1` is the key itself,
/// `2` is `name (2).txt`, and so on.
///
/// The stem is what comes before the *last* dot of the file name, unless that dot is
/// the first character (`.bashrc` has no extension) or the name has none at all. Two
/// segments are decided separately, so `a.b/name.txt` renames the file, never the
/// directory.
#[must_use]
pub fn rename_candidate(raw: &str, attempt: u32) -> String {
    if attempt <= 1 {
        return raw.to_owned();
    }
    let (directory, name) = match raw.rsplit_once('/') {
        Some((directory, name)) => (format!("{directory}/"), name),
        None => (String::new(), raw),
    };
    let (stem, extension) = split_extension(name);
    format!("{directory}{stem} ({attempt}){extension}")
}

/// A file name split into the part a rename keeps and the extension it keeps attached,
/// with the dot included in the extension.
fn split_extension(name: &str) -> (&str, &str) {
    match name.rfind('.') {
        Some(0) | None => (name, ""),
        Some(index) => (&name[..index], &name[index..]),
    }
}

/// Why `raw` is not a legal namespace segment, or `None` when it is.
///
/// This is the pool's own statement about names, a little stricter than
/// [`ObjectKey::new`]:
///
/// * `ObjectKey` already refuses an empty key, a NUL, an absolute key, a backslash,
///   control characters and empty/`.`/`..` segments;
/// * on top of that, a segment ending in `.` or a space is refused, because Windows
///   strips them and two member keys would become one path;
/// * and a segment holding `:` is refused, because Windows reads it as an alternate
///   data stream (`name:stream`).
///
/// The reason is a short clause, not a formatted error: it goes into a report line
/// beside the key it is about.
#[must_use]
pub fn namespace_refusal(raw: &str) -> Option<&'static str> {
    if let Err(error) = ObjectKey::new(raw.to_owned()) {
        return Some(match error {
            s3drive_core::CoreError::EmptyObjectKey => "the key is empty",
            s3drive_core::CoreError::ObjectKeyContainsNul => "the key carries a NUL byte",
            s3drive_core::CoreError::AbsoluteObjectKey(_) => "the key is an absolute path",
            s3drive_core::CoreError::InvalidObjectKeySegment(_) => {
                "a segment is empty, '.', '..', or carries a backslash or a control character"
            }
            _ => "the key is not a relative, slash-separated key",
        });
    }
    if raw.len() > MAX_KEY_BYTES {
        return Some("the key is longer than 1024 bytes");
    }
    for segment in raw.split('/') {
        if segment.ends_with('.') || segment.ends_with(' ') {
            return Some("a segment ends with a dot or a space, which Windows strips");
        }
        if segment.contains(':') {
            return Some("a segment carries a colon, which Windows reads as a data stream");
        }
    }
    None
}

/// Whether the pool can hold a key this pass wants to write: the same rules plus the
/// size the catalog accepts, checked on the *composed* key rather than on the member's
/// spelling.
#[must_use]
pub fn catalog_key_refusal(key: &str) -> Option<&'static str> {
    if key.len() > MAX_KEY_BYTES {
        return Some("the pool key this would need is longer than 1024 bytes");
    }
    namespace_refusal(key)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn member() -> MemberId {
        MemberId::new("b2").unwrap()
    }

    #[test]
    fn a_members_tree_hangs_under_its_own_namespace() {
        assert_eq!(member_namespace(&member()), "foreign/b2/");
        assert_eq!(
            namespace_key(&member(), "projects/notes.txt"),
            "foreign/b2/projects/notes.txt"
        );
    }

    #[test]
    fn a_rename_chain_walks_the_name_and_not_the_directory() {
        assert_eq!(
            rename_candidate("projects/notes.txt", 1),
            "projects/notes.txt"
        );
        assert_eq!(
            rename_candidate("projects/notes.txt", 2),
            "projects/notes (2).txt"
        );
        assert_eq!(
            rename_candidate("projects/notes.txt", 12),
            "projects/notes (12).txt"
        );
        assert_eq!(rename_candidate("notes", 2), "notes (2)");
        assert_eq!(rename_candidate(".bashrc", 2), ".bashrc (2)");
        assert_eq!(
            rename_candidate("a.b/name.tar.gz", 2),
            "a.b/name.tar (2).gz"
        );
    }

    #[test]
    fn the_legal_segment_rules_are_the_pools_plus_windows() {
        assert_eq!(namespace_refusal("projects/notes.txt"), None);
        assert_eq!(namespace_refusal("projects/a/b"), None);
        // ObjectKey's own refusals
        assert!(namespace_refusal("").is_some());
        assert!(namespace_refusal("a//b").is_some());
        assert!(namespace_refusal("a/../b").is_some());
        assert!(namespace_refusal("/absolute").is_some());
        assert!(namespace_refusal("C:/drive").is_some());
        assert!(namespace_refusal("back\\slash").is_some());
        assert!(namespace_refusal("ctrl\u{1}char").is_some());
        // the two Windows rules this module adds
        assert!(namespace_refusal("trailing.").is_some());
        assert!(namespace_refusal("dir /file").is_some());
        assert!(namespace_refusal("dir/name:stream").is_some());
        // a dot inside a segment is fine
        assert_eq!(namespace_refusal("dir.with.dots/file"), None);
    }

    #[test]
    fn a_composed_key_is_checked_against_the_catalogs_limit() {
        let long = "x".repeat(MAX_KEY_BYTES - 4);
        assert!(catalog_key_refusal(&namespace_key(&member(), &long)).is_some());
        assert_eq!(catalog_key_refusal("foreign/b2/a"), None);
    }
}
