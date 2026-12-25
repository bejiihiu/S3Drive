//! The S3 providers this build knows by name.
//!
//! A label is not a promise. Knowing a provider means the docs can say "aws
//! reports usage daily, and only through CloudWatch"; it never means "this
//! endpoint honours conditional writes". That is what `MemberSpec`'s honesty
//! flags are for.

use std::fmt;

use serde::{Deserialize, Serialize};

/// A known provider, or `Custom` for anything else.
///
/// `Custom` is not "something we forgot": with a custom endpoint nothing about
/// limits, quota reporting or conditional-write behaviour may be assumed, and
/// its failure domain is its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProviderKind {
    /// AWS S3. `aws` is accepted as an alias because that is what people type.
    #[serde(alias = "aws")]
    S3,
    /// Cloudflare R2.
    R2,
    /// Backblaze B2's S3 surface.
    B2,
    /// A self-hosted MinIO.
    Minio,
    /// Any other S3-compatible endpoint.
    Custom,
}

impl ProviderKind {
    /// Every variant, in a stable order.
    pub const ALL: [ProviderKind; 5] = [
        ProviderKind::S3,
        ProviderKind::R2,
        ProviderKind::B2,
        ProviderKind::Minio,
        ProviderKind::Custom,
    ];

    /// The label used in config, in pool status and in a failure domain key.
    pub fn label(self) -> &'static str {
        match self {
            ProviderKind::S3 => "s3",
            ProviderKind::R2 => "r2",
            ProviderKind::B2 => "b2",
            ProviderKind::Minio => "minio",
            ProviderKind::Custom => "custom",
        }
    }

    /// The label used in a failure domain key.
    ///
    /// AWS is `aws` here and `s3` in config: the domain key is what documents
    /// and the catalog already store, and renaming it would quietly change
    /// which copies count as distinct.
    pub fn domain_label(self) -> &'static str {
        match self {
            ProviderKind::S3 => "aws",
            other => other.label(),
        }
    }

    /// Parse a label, case-insensitively, accepting `aws` for [`ProviderKind::S3`].
    pub fn from_label(label: &str) -> Option<Self> {
        let label = label.trim().to_ascii_lowercase();
        if label == "aws" {
            return Some(ProviderKind::S3);
        }
        ProviderKind::ALL
            .into_iter()
            .find(|kind| kind.label() == label.as_str())
    }
}

impl fmt::Display for ProviderKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.label())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn labels_round_trip() {
        for kind in ProviderKind::ALL {
            assert_eq!(ProviderKind::from_label(kind.label()), Some(kind));
        }
        assert_eq!(ProviderKind::from_label("AWS"), Some(ProviderKind::S3));
        assert_eq!(ProviderKind::from_label(" s3 "), Some(ProviderKind::S3));
        assert_eq!(ProviderKind::from_label("wasabi"), None);
    }

    #[test]
    fn serde_labels_are_the_config_labels() {
        assert_eq!(serde_json::to_string(&ProviderKind::S3).unwrap(), "\"s3\"");
        assert_eq!(
            serde_json::from_str::<ProviderKind>("\"aws\"").unwrap(),
            ProviderKind::S3
        );
        assert_eq!(
            serde_json::from_str::<ProviderKind>("\"minio\"").unwrap(),
            ProviderKind::Minio
        );
        assert!(serde_json::from_str::<ProviderKind>("\"s3 drive\"").is_err());
    }
}
