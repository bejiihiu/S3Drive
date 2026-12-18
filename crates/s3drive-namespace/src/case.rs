//! Case policies: how names are compared for equality and collisions.
//!
//! windows (and NTFS, in its default configuration) is case-insensitive but
//! case-preserving: `File.txt` and `file.txt` are the same file. S3 keys are
//! case-sensitive byte strings, so a bucket can happily contain both.
//!
//! - [`CasePolicy::Insensitive`] is the windows default. managed mode uses
//!   it, and the in-memory index enforces it: creating `file.txt` next to
//!   `File.txt` is a [`crate::IndexError::CaseCollision`], never a silent
//!   overwrite or a second entry that windows could not tell apart.
//! - [`CasePolicy::Sensitive`] is the native-mode default: names compare
//!   byte-exactly, mirroring S3. presenting such a bucket in windows still
//!   needs the collision *detection* below — see [`CasePolicy::collision_groups`].

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// How file and directory names compare.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CasePolicy {
    /// Exact comparison. `File.txt` and `file.txt` are different names.
    Sensitive,
    /// Unicode-lowercase comparison. `File.txt` and `file.txt` are the same name.
    ///
    /// note this approximates NTFS: windows uses its own upcase table, not
    /// full Unicode case folding, so a handful of exotic codepoints could
    /// disagree with a real NTFS volume. ASCII and common scripts agree.
    #[default]
    Insensitive,
}

impl CasePolicy {
    /// The comparison key for a name under this policy.
    ///
    /// sensitive: the name itself. insensitive: its Unicode lowercase form.
    #[must_use]
    pub fn comparison_key(&self, name: &str) -> String {
        match self {
            Self::Sensitive => name.to_owned(),
            Self::Insensitive => name.to_lowercase(),
        }
    }

    /// Do two names compare equal under this policy?
    #[must_use]
    pub fn names_equal(&self, a: &str, b: &str) -> bool {
        self.comparison_key(a) == self.comparison_key(b)
    }

    /// Find groups of *distinct* names that collide under this policy.
    ///
    /// this is the bucket-scan tool: listing a native bucket may turn up
    /// `File.txt`, `file.txt`, and `FILE.TXT` as three separate keys, and
    /// windows cannot represent that. group them, sort groups by comparison
    /// key, keep input order inside each group. identical repeats of the
    /// exact same string are not a collision and are ignored. under
    /// [`CasePolicy::Sensitive`] the result is always empty.
    #[must_use]
    pub fn collision_groups<'a>(&self, names: &[&'a str]) -> Vec<Vec<&'a str>> {
        let mut by_key: BTreeMap<String, Vec<&'a str>> = BTreeMap::new();
        for name in names {
            by_key
                .entry(self.comparison_key(name))
                .or_default()
                .push(name);
        }
        by_key
            .into_values()
            .filter(|group| {
                // a collision needs at least two *different* spellings
                let mut distinct = group.iter();
                match distinct.next() {
                    Some(first) => distinct.any(|other| other != first),
                    None => false,
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn insensitive_folds_case() {
        let p = CasePolicy::Insensitive;
        assert!(p.names_equal("File.TXT", "file.txt"));
        assert!(p.names_equal("Ümläut", "ümläut"));
        assert_eq!(p.comparison_key("AbC"), "abc");
    }

    #[test]
    fn sensitive_is_exact() {
        let p = CasePolicy::Sensitive;
        assert!(!p.names_equal("File.txt", "file.txt"));
        assert_eq!(p.comparison_key("AbC"), "AbC");
    }

    #[test]
    fn collision_groups_find_case_variants() {
        let names = [
            "File.txt",
            "file.txt",
            "FILE.TXT",
            "other.md",
            "Other.md",
            "unique.rs",
            "file.txt",
        ];
        let groups = CasePolicy::Insensitive.collision_groups(&names);
        assert_eq!(
            groups,
            vec![
                vec!["File.txt", "file.txt", "FILE.TXT", "file.txt"],
                vec!["other.md", "Other.md"],
            ]
        );
        assert!(CasePolicy::Sensitive.collision_groups(&names).is_empty());
    }

    #[test]
    fn exact_repeats_are_not_collisions() {
        let names = ["a.txt", "a.txt", "b.txt"];
        assert!(CasePolicy::Insensitive.collision_groups(&names).is_empty());
    }
}
