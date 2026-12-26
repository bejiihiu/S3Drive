//! The provider profile a mount may state for its endpoint.
//!
//! Nothing here is a measurement: a conformance probe is what *confirms* a
//! capability, and the document only records what that probe found (or what an
//! operator is willing to vouch for). The reason the document has a say at all
//! is that the adapter's default is honest-unknown, and an endpoint that was
//! never confirmed refuses to commit -- a volume that mounts and cannot write
//! is a confusing thing to hand a user.

use s3drive_core::ChecksumAlgorithm;
use serde::{Deserialize, Serialize};

use crate::error::ConfigError;

/// What the document says about one capability.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CapabilityState {
    /// Probed and present: the endpoint honours it.
    Confirmed,
    /// Probed and absent (or documented as ignored): never send it.
    Unavailable,
    /// Not probed. The engine treats this as unavailable for anything that
    /// guards a write, because a condition the provider ignores loses other
    /// clients' data silently.
    #[default]
    Unknown,
}

impl CapabilityState {
    /// Every word the document (and an environment override) accepts.
    pub const ALL: [Self; 3] = [Self::Confirmed, Self::Unavailable, Self::Unknown];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Confirmed => "confirmed",
            Self::Unavailable => "unavailable",
            Self::Unknown => "unknown",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|state| state.as_str() == value.trim().to_ascii_lowercase())
    }
}

/// How requests address a bucket. This one is a configuration fact rather than
/// a probe result -- there is nothing to confirm -- so it has no "unknown"
/// state; `auto` simply leaves the SDK's virtual-hosted default alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Addressing {
    /// Let the client decide (virtual-hosted for an AWS-style endpoint).
    #[default]
    #[serde(alias = "virtual")]
    Auto,
    /// Path-style only: `endpoint/bucket/key`. MinIO, SeaweedFS, Ceph and most
    /// other S3 clones answer nothing but this.
    Path,
}

impl Addressing {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Path => "path",
        }
    }

    /// Whether the client has to be told to use `endpoint/bucket/key`.
    pub const fn is_path_style(self) -> bool {
        matches!(self, Self::Path)
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            // the one name that means "not path-style" on purpose
            "auto" | "virtual" => Some(Self::Auto),
            "path" | "path-style" => Some(Self::Path),
            _ => None,
        }
    }
}

/// The `[mounts.<name>.capabilities]` table.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilitiesConfig {
    /// `If-Match` / `If-None-Match` on put, delete and copy.
    #[serde(default)]
    pub conditional_writes: CapabilityState,
    /// The same headers on `CompleteMultipartUpload`, which an endpoint may
    /// answer differently from a put.
    #[serde(default)]
    pub conditional_complete: CapabilityState,
    /// `If-Match` on `DeleteObject`. A separate axis from the put conditions:
    /// an endpoint may honour one and not the other, and the adapter default
    /// only assumes it for Amazon S3 itself. A member that has not been probed
    /// or confirmed stays `unknown` and the adapter refuses to send a condition
    /// on a delete rather than risking an unconditional one.
    #[serde(default, skip_serializing_if = "is_unknown_state")]
    pub conditional_delete: CapabilityState,
    /// Multipart upload at all. Without it a commit larger than the
    /// single-put threshold cannot land: the engine refuses the shape before
    /// it asks the endpoint for an upload.
    #[serde(default)]
    pub multipart: CapabilityState,
    /// Checksums the endpoint accepts on put / part / complete, by name.
    #[serde(default)]
    pub checksums: Vec<ChecksumAlgorithm>,
    #[serde(default)]
    pub addressing: Addressing,
}

/// Keep the default `unknown` out of rendered documents so adding the knob
/// does not rewrite every existing `[capabilities]` table it never set.
fn is_unknown_state(state: &CapabilityState) -> bool {
    *state == CapabilityState::Unknown
}

impl CapabilitiesConfig {
    /// Did the document leave the one answer a commit actually depends on
    /// open? Then a mount says so out loud instead of letting the user find
    /// out at the first save.
    ///
    /// Only `conditional_writes` decides this. It is the answer
    /// `resolve_condition` reads before every commit, and it is what makes a
    /// volume read-only in practice. A stated `multipart` or
    /// `conditional_complete` is a different promise: neither of them lets a
    /// plain put carry a condition, so neither of them makes this document
    /// safe to write with.
    pub fn is_unproven(&self) -> bool {
        self.conditional_writes == CapabilityState::Unknown
    }

    pub fn validate(&self, field_prefix: &str) -> Result<(), ConfigError> {
        // the list is a set: the same algorithm twice is a typo, not a wish
        for (index, algorithm) in self.checksums.iter().enumerate() {
            if self.checksums[..index].contains(algorithm) {
                return Err(ConfigError::invalid(
                    format!("{field_prefix}.checksums"),
                    format!("{algorithm} is listed twice"),
                ));
            }
        }
        Ok(())
    }
}

/// The algorithm behind a document spelling, exactly as `ChecksumAlgorithm`
/// serializes it (`kebab-case`). Lives here so an environment override parses
/// the same words the file does.
pub fn checksum_by_name(name: &str) -> Option<ChecksumAlgorithm> {
    let name = name.trim();
    const NAMES: [(&str, ChecksumAlgorithm); 10] = [
        ("crc32", ChecksumAlgorithm::Crc32),
        ("crc32c", ChecksumAlgorithm::Crc32c),
        ("crc64-nvme", ChecksumAlgorithm::Crc64Nvme),
        ("md5", ChecksumAlgorithm::Md5),
        ("sha1", ChecksumAlgorithm::Sha1),
        ("sha256", ChecksumAlgorithm::Sha256),
        ("sha512", ChecksumAlgorithm::Sha512),
        ("xxhash3", ChecksumAlgorithm::Xxhash3),
        ("xxhash64", ChecksumAlgorithm::Xxhash64),
        ("xxhash128", ChecksumAlgorithm::Xxhash128),
    ];
    NAMES
        .iter()
        .find(|(word, _)| *word == name)
        .map(|(_, algorithm)| *algorithm)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn the_words_match_what_serde_accepts() {
        for state in CapabilityState::ALL {
            let parsed: CapabilityState =
                toml::from_str(&format!("conditional_writes = \"{}\"\n", state.as_str()))
                    .map(|table: Table| table.conditional_writes)
                    .unwrap();
            assert_eq!(parsed, state);
            assert_eq!(CapabilityState::parse(state.as_str()), Some(state));
        }
        assert_eq!(CapabilityState::parse("nonsense"), None);
    }

    #[derive(serde::Deserialize)]
    struct Table {
        conditional_writes: CapabilityState,
    }

    #[test]
    fn addressing_takes_the_one_spelling_that_means_virtual_hosted() {
        for word in ["auto", "virtual", "AUTO"] {
            assert_eq!(Addressing::parse(word), Some(Addressing::Auto));
        }
        for word in ["path", "path-style"] {
            assert_eq!(Addressing::parse(word), Some(Addressing::Path));
        }
        assert_eq!(Addressing::parse("bucket-in-the-host"), None);
        assert!(!Addressing::default().is_path_style());
        assert!(Addressing::Path.is_path_style());
    }

    #[test]
    fn every_checksum_name_parses_the_way_it_serializes() {
        // kebab-case is what `ChecksumAlgorithm` writes into the document, so
        // the override parser has to accept exactly those words
        for name in [
            "crc32",
            "crc32c",
            "crc64-nvme",
            "md5",
            "sha1",
            "sha256",
            "sha512",
            "xxhash3",
            "xxhash64",
            "xxhash128",
        ] {
            let parsed = checksum_by_name(name).unwrap_or_else(|| panic!("{name} did not parse"));
            let from_toml: ChecksumAlgorithm = toml::from_str(&format!("checksum = \"{name}\"\n"))
                .map(|table: ChecksumTable| table.checksum)
                .unwrap();
            assert_eq!(parsed, from_toml, "{name}");
        }
        assert!(checksum_by_name("blake3").is_none());
        assert!(checksum_by_name("").is_none());
    }

    #[derive(serde::Deserialize)]
    struct ChecksumTable {
        checksum: ChecksumAlgorithm,
    }

    #[test]
    fn listing_the_same_algorithm_twice_is_a_typo() {
        let config = CapabilitiesConfig {
            checksums: vec![ChecksumAlgorithm::Sha256, ChecksumAlgorithm::Sha256],
            ..CapabilitiesConfig::default()
        };
        let error = config.validate("mounts.m.capabilities").unwrap_err();
        assert!(error.to_string().contains("twice"), "{error}");
        let once = CapabilitiesConfig {
            checksums: vec![ChecksumAlgorithm::Sha256, ChecksumAlgorithm::Sha1],
            ..CapabilitiesConfig::default()
        };
        assert!(once.validate("mounts.m.capabilities").is_ok());
    }

    #[test]
    fn an_empty_profile_is_unproven_and_an_answered_put_is_not() {
        assert!(CapabilitiesConfig::default().is_unproven());
        let declared_absent = CapabilitiesConfig {
            conditional_writes: CapabilityState::Unavailable,
            ..CapabilitiesConfig::default()
        };
        assert!(!declared_absent.is_unproven());
        let declared_present = CapabilitiesConfig {
            conditional_writes: CapabilityState::Confirmed,
            ..CapabilitiesConfig::default()
        };
        assert!(!declared_present.is_unproven());
    }

    #[test]
    fn only_conditional_delete_does_not_make_a_profile_proven() {
        // the delete axis guards garbage collection and lock release, not a
        // commit: a profile that states only that still mounts read-only
        let profile = CapabilitiesConfig {
            conditional_delete: CapabilityState::Confirmed,
            ..CapabilitiesConfig::default()
        };
        assert!(profile.is_unproven());
    }

    #[test]
    fn only_the_put_answer_decides_whether_a_profile_is_unproven() {
        // `unproven` guards the sentence "the volume will mount and refuse to
        // write", and what refuses a write is conditional_writes alone. every
        // other answer leaves that sentence true, so it must leave the flag on
        // -- stating multipart or a complete is not a promise about a put.
        for writes in CapabilityState::ALL {
            for complete in CapabilityState::ALL {
                for multipart in CapabilityState::ALL {
                    let profile = CapabilitiesConfig {
                        conditional_writes: writes,
                        conditional_complete: complete,
                        multipart,
                        ..CapabilitiesConfig::default()
                    };
                    assert_eq!(
                        profile.is_unproven(),
                        writes == CapabilityState::Unknown,
                        "writes={writes:?} complete={complete:?} multipart={multipart:?}"
                    );
                }
            }
        }
        // the combination the gap report names: everything but the put answered
        let everything_else = CapabilitiesConfig {
            conditional_complete: CapabilityState::Confirmed,
            multipart: CapabilityState::Confirmed,
            checksums: vec![ChecksumAlgorithm::Sha256],
            ..CapabilitiesConfig::default()
        };
        assert!(
            everything_else.is_unproven(),
            "a volume whose puts are unconfirmed still cannot write"
        );
    }
}
