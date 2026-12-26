//! ChunkPolicy: defaults, `[pool.chunks]` mapping, longest-prefix rules,
//! path normalization and the validation refusals.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_chunk::{
    ChunkEncoding, ChunkError, ChunkPolicy, ChunkRule, Protection, normalize_rule_path,
    validate_rule_path,
};
use s3drive_config::ByteSize;
use s3drive_config::pool::{ChunkDedup, ChunkProtection, ChunksRuleSection, ChunksSection};

const MIB: u64 = 1 << 20;

fn rule(path: &str, protection: Protection) -> ChunkRule {
    ChunkRule {
        path: path.to_owned(),
        protection,
    }
}

#[test]
fn defaults_match_the_designed_profile() {
    let policy = ChunkPolicy::default();
    assert_eq!(policy.chunk_size, 16 * MIB);
    assert_eq!(policy.protection, Protection::Single);
    assert!(policy.rules.is_empty());
    assert!(!policy.dedup);
    assert_eq!(policy.block_cache_bytes, 64 << 20);
    assert_eq!(policy.read_concurrency, 4);
    assert_eq!(policy.write_concurrency, 2);
    assert_eq!(policy.max_manifest_bytes, 64 << 20);
    policy.validate().unwrap();
}

#[test]
fn section_defaults_map_to_policy_defaults() {
    assert_eq!(
        ChunkPolicy::from_section(&ChunksSection::default()),
        ChunkPolicy::default()
    );
}

#[test]
fn section_maps_every_knob() {
    let section = ChunksSection {
        chunk_size: ByteSize::from_bytes(8 * MIB),
        protection: ChunkProtection::Mirror2,
        dedup: ChunkDedup::Pool,
        block_cache_mb: 0,
        read_concurrency: 16,
        write_concurrency: 8,
        gc_grace_hours: 24,
        max_manifest_bytes: ByteSize::from_bytes(MIB),
        rules: vec![ChunksRuleSection {
            path: "media/".to_owned(),
            protection: ChunkProtection::Ec42,
        }],
    };
    let policy = ChunkPolicy::from_section(&section);
    assert_eq!(policy.chunk_size, 8 * MIB);
    assert_eq!(policy.protection, Protection::Mirror2);
    assert!(policy.dedup);
    assert_eq!(policy.block_cache_bytes, 0);
    assert_eq!(policy.read_concurrency, 16);
    assert_eq!(policy.write_concurrency, 8);
    assert_eq!(policy.max_manifest_bytes, MIB as usize);
    assert_eq!(policy.rules, vec![rule("media/", Protection::Ec42)]);
    policy.validate().unwrap();
}

#[test]
fn longest_prefix_wins_and_directory_boundary_is_respected() {
    let policy = ChunkPolicy {
        protection: Protection::Single,
        rules: vec![
            rule("media/", Protection::Ec42),
            rule("media/clips/", Protection::Mirror2),
            rule("docs/", Protection::Mirror2),
        ],
        ..ChunkPolicy::default()
    };
    policy.validate().unwrap();

    assert_eq!(policy.protection_for(None), Protection::Single);
    assert_eq!(
        policy.protection_for(Some("media/clip.mkv")),
        Protection::Ec42
    );
    assert_eq!(
        policy.protection_for(Some("media/clips/holiday.mp4")),
        Protection::Mirror2
    );
    // a file named `clips` directly under media/ is not inside clips/
    assert_eq!(policy.protection_for(Some("media/clips")), Protection::Ec42);
    // a file named `media` is not inside media/
    assert_eq!(policy.protection_for(Some("media")), Protection::Single);
    assert_eq!(policy.protection_for(Some("mediax/a")), Protection::Single);
    assert_eq!(
        policy.protection_for(Some("docs/a/b.txt")),
        Protection::Mirror2
    );
    assert_eq!(
        policy.protection_for(Some("documents/a")),
        Protection::Single
    );
    assert_eq!(
        policy.protection_for(Some("other/file")),
        Protection::Single
    );
}

#[test]
fn root_rule_matches_everything_but_a_longer_prefix_still_wins() {
    let policy = ChunkPolicy {
        protection: Protection::Single,
        rules: vec![
            rule("", Protection::Mirror2),
            rule("media/", Protection::Ec42),
        ],
        ..ChunkPolicy::default()
    };
    policy.validate().unwrap();

    assert_eq!(policy.protection_for(None), Protection::Single);
    assert_eq!(
        policy.protection_for(Some("anything/at/all")),
        Protection::Mirror2
    );
    assert_eq!(policy.protection_for(Some("media/x")), Protection::Ec42);
    // an unnormalizable logical path matches no rule, not even the root
    assert_eq!(policy.protection_for(Some("/leading")), Protection::Single);
    assert_eq!(policy.protection_for(Some("a/../b")), Protection::Single);
}

#[test]
fn encoding_follows_protection() {
    let policy = ChunkPolicy {
        protection: Protection::Mirror2,
        rules: vec![rule("media/", Protection::Ec42)],
        ..ChunkPolicy::default()
    };
    assert_eq!(policy.encoding_for(Some("media/a")), ChunkEncoding::Ec42);
    assert_eq!(policy.encoding_for(Some("docs/a")), ChunkEncoding::Raw);
    assert_eq!(policy.encoding_for(None), ChunkEncoding::Raw);
}

#[test]
fn normalization_adds_one_trailing_slash() {
    assert_eq!(normalize_rule_path("media").unwrap(), "media/");
    assert_eq!(normalize_rule_path("media/").unwrap(), "media/");
    assert_eq!(normalize_rule_path("a/b/c").unwrap(), "a/b/c/");
    assert_eq!(normalize_rule_path("").unwrap(), "");
    assert_eq!(normalize_rule_path("a/b//").unwrap(), "a/b/");
}

#[test]
fn bad_rule_paths_are_refused() {
    for bad in ["/leading", "a\\b", "a/../b", "a/./b", "a//b", "a\u{0007}b"] {
        assert!(
            normalize_rule_path(bad).is_err(),
            "path {bad:?} should be refused"
        );
    }
    let too_long = "a".repeat(1025);
    assert!(normalize_rule_path(&too_long).is_err());
    // exactly at the limit is still fine
    let at_limit = "a".repeat(1023) + "/";
    assert_eq!(normalize_rule_path(&at_limit).unwrap(), at_limit);
}

#[test]
fn globs_and_non_normalized_paths_are_refused_by_validation() {
    for glob in ["media/*", "media/?.mp4", "a/[0-9]/", "x*"] {
        let error = ChunkRule::new(glob, Protection::Ec42).unwrap_err();
        assert!(
            matches!(error, ChunkError::InvalidPolicy(_)),
            "{glob:?}: {error:?}"
        );
        let message = error.to_string();
        assert!(message.contains("glob"), "{message}");
        assert!(validate_rule_path(glob).is_err());
    }
    // "media" normalizes to "media/", so it is not a normalized rule path
    assert!(validate_rule_path("media").is_err());
    assert!(validate_rule_path("media/").is_ok());
    assert!(validate_rule_path("").is_ok());
    assert_eq!(
        ChunkRule::new("media", Protection::Mirror2).unwrap(),
        rule("media/", Protection::Mirror2)
    );
}

#[test]
fn policy_validation_refuses_bad_rule_paths_and_duplicates() {
    let policy = ChunkPolicy {
        rules: vec![rule("media", Protection::Ec42)],
        ..ChunkPolicy::default()
    };
    let error = policy.validate().unwrap_err();
    assert!(matches!(error, ChunkError::InvalidPolicy(_)));
    assert!(error.to_string().contains("not normalized"), "{error}");

    let policy = ChunkPolicy {
        rules: vec![
            rule("media/", Protection::Ec42),
            rule("media/", Protection::Mirror2),
        ],
        ..ChunkPolicy::default()
    };
    let error = policy.validate().unwrap_err();
    let message = error.to_string();
    assert!(message.contains("more than once"), "{message}");
    assert!(message.contains("rule 1"), "{message}");
}

#[test]
fn validation_ranges_follow_the_config_section() {
    let bad_sizes = [0, 1, 2 * MIB, 4 * MIB - 1, 5 * MIB, 128 * MIB, u64::MAX];
    for size in bad_sizes {
        let policy = ChunkPolicy {
            chunk_size: size,
            ..ChunkPolicy::default()
        };
        let error = policy.validate().unwrap_err();
        assert!(matches!(error, ChunkError::InvalidPolicy(_)), "{size}");
        assert!(error.to_string().contains("chunk_size"), "{error}");
    }
    for good in [4 * MIB, 8 * MIB, 16 * MIB, 32 * MIB, 64 * MIB] {
        let policy = ChunkPolicy {
            chunk_size: good,
            ..ChunkPolicy::default()
        };
        policy.validate().unwrap();
    }

    let base = ChunkPolicy::default();
    assert!(
        ChunkPolicy {
            block_cache_bytes: 4096 << 20,
            ..base.clone()
        }
        .validate()
        .is_ok()
    );
    assert!(
        ChunkPolicy {
            block_cache_bytes: (4096 << 20) + 1,
            ..base.clone()
        }
        .validate()
        .is_err()
    );
    for bad in [0, 17] {
        assert!(
            ChunkPolicy {
                read_concurrency: bad,
                ..base.clone()
            }
            .validate()
            .is_err()
        );
    }
    assert!(
        ChunkPolicy {
            read_concurrency: 16,
            ..base.clone()
        }
        .validate()
        .is_ok()
    );
    for bad in [0, 9] {
        assert!(
            ChunkPolicy {
                write_concurrency: bad,
                ..base.clone()
            }
            .validate()
            .is_err()
        );
    }
    assert!(
        ChunkPolicy {
            write_concurrency: 8,
            ..base.clone()
        }
        .validate()
        .is_ok()
    );
    for bad in [0, (1 << 20) - 1, (256 << 20) + 1] {
        assert!(
            ChunkPolicy {
                max_manifest_bytes: bad,
                ..base.clone()
            }
            .validate()
            .is_err()
        );
    }
    for good in [1 << 20, 256 << 20] {
        assert!(
            ChunkPolicy {
                max_manifest_bytes: good,
                ..base.clone()
            }
            .validate()
            .is_ok()
        );
    }
}

#[test]
fn validate_on_matches_validate() {
    let policy = ChunkPolicy {
        chunk_size: 5 * MIB,
        ..ChunkPolicy::default()
    };
    assert!(policy.clone().validated().is_err());
    assert!(ChunkPolicy::default().validated().is_ok());
}

#[test]
fn one_protection_vocabulary_across_config_capacity_and_manifest() {
    assert_eq!(ChunkProtection::Mirror2, Protection::Mirror2);
    assert_eq!(s3drive_capacity::Protection::Ec42, Protection::Ec42);
    assert_eq!(s3drive_capacity::ChunkEncoding::Ec42, ChunkEncoding::Ec42);
    // the wire labels are one set of strings across the whole tree
    for (value, label) in [
        (Protection::Single, "\"single\""),
        (Protection::Mirror2, "\"mirror-2\""),
        (Protection::Ec42, "\"ec-4-2\""),
    ] {
        assert_eq!(serde_json::to_string(&value).unwrap(), label);
        assert_eq!(value.as_str(), label.trim_matches('"'));
    }
    for (value, label) in [
        (ChunkEncoding::Raw, "\"raw\""),
        (ChunkEncoding::Ec42, "\"ec-4-2\""),
    ] {
        assert_eq!(serde_json::to_string(&value).unwrap(), label);
        assert_eq!(value.as_str(), label.trim_matches('"'));
    }
    let section = ChunksSection {
        protection: ChunkProtection::Ec42,
        rules: vec![ChunksRuleSection {
            path: "media/".to_owned(),
            protection: ChunkProtection::Mirror2,
        }],
        ..ChunksSection::default()
    };
    let policy = ChunkPolicy::from_section(&section);
    assert_eq!(policy.protection, Protection::Ec42);
    assert_eq!(policy.rules.len(), 1);
    assert_eq!(policy.rules[0].protection, Protection::Mirror2);
    assert_eq!(policy.encoding_for(None), ChunkEncoding::Ec42);
    assert_eq!(
        policy.encoding_for(Some("media/clip.mkv")),
        ChunkEncoding::Raw
    );
}
