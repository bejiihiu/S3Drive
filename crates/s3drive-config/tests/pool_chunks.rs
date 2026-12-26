//! `[pool.chunks]` as a document: defaults, round-trip and every refusal.
//!
//! One test per row of the configuration section in the design, because a
//! refusal nobody pinned is a refusal that quietly turns into "parsed and
//! ignored". Every refusal asserts the *document path* in the message.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_config::Config;
use s3drive_config::pool::{ChunkDedup, ChunkProtection, ChunksSection};

const BASE: &str = r#"
[pool]
name = "production"
drive_letter = "P:"

[pool.metadata]
member = "aws"

[[pool.members]]
id = "aws"
provider = "s3"
endpoint = "https://s3.example.com"
bucket = "projects"
capacity_limit = "100GB"

[pool.members.capabilities]
conditional_writes = "confirmed"
"#;

fn with_section(section: &str) -> String {
    BASE.replace("[pool.metadata]", &format!("{section}\n\n[pool.metadata]"))
}

/// A document with `members` write-eligible members, each with its own
/// declared failure domain `named:dN`.
fn document_with_domains(members: usize, section: &str) -> String {
    let mut text = String::from("[pool]\nname = \"production\"\ndrive_letter = \"P:\"\n\n");
    text.push_str(section);
    text.push_str("\n\n[pool.metadata]\nmember = \"m0\"\n");
    for index in 0..members {
        text.push_str(&format!(
            "\n[[pool.members]]\nid = \"m{index}\"\nprovider = \"s3\"\n\
             endpoint = \"https://s3-{index}.example.com\"\nbucket = \"bucket-{index}\"\n\
             capacity_limit = \"100GB\"\nfailure_domain = \"named:d{index}\"\n\n\
             [pool.members.capabilities]\nconditional_writes = \"confirmed\"\n"
        ));
    }
    text
}

fn refusal(text: &str) -> String {
    match Config::from_toml_str(text) {
        Ok(_) => panic!("expected a refusal for:\n{text}"),
        Err(error) => error.to_string(),
    }
}

fn assert_names(message: &str, expected: &str) {
    assert!(
        message.contains(expected),
        "the refusal must name {expected:?}: {message}"
    );
}

#[test]
fn defaults_when_section_absent_are_the_designed_profile() {
    let config = Config::from_toml_str(BASE).unwrap();
    let chunks = &config.pool.as_ref().unwrap().chunks;
    assert_eq!(chunks.chunk_size.as_bytes(), 16 * 1024 * 1024);
    assert_eq!(chunks.protection, ChunkProtection::Single);
    assert_eq!(chunks.dedup, ChunkDedup::Off);
    assert_eq!(chunks.block_cache_mb, 64);
    assert_eq!(chunks.read_concurrency, 4);
    assert_eq!(chunks.write_concurrency, 2);
    assert_eq!(chunks.gc_grace_hours, 24);
    assert_eq!(chunks.max_manifest_bytes.as_bytes(), 64 * 1024 * 1024);
    assert!(chunks.rules.is_empty());
    assert_eq!(chunks, &ChunksSection::default());
}

#[test]
fn explicit_section_parses_and_round_trips() {
    let text = document_with_domains(
        2,
        r#"[pool.chunks]
chunk_size = "32MiB"
protection = "mirror-2"
dedup = "pool"
block_cache_mb = 128
read_concurrency = 8
write_concurrency = 4
gc_grace_hours = 48
max_manifest_bytes = "128MiB"

[[pool.chunks.rules]]
path = "media/"
protection = "mirror-2"

[[pool.chunks.rules]]
path = "cold/"
protection = "single""#,
    );
    let config = Config::from_toml_str(&text).unwrap();
    let pool = config.pool.as_ref().unwrap();
    let chunks = &pool.chunks;
    assert_eq!(chunks.chunk_size.as_bytes(), 32 * 1024 * 1024);
    assert_eq!(chunks.protection, ChunkProtection::Mirror2);
    assert_eq!(chunks.dedup, ChunkDedup::Pool);
    assert_eq!(chunks.block_cache_mb, 128);
    assert_eq!(chunks.read_concurrency, 8);
    assert_eq!(chunks.write_concurrency, 4);
    assert_eq!(chunks.gc_grace_hours, 48);
    assert_eq!(chunks.max_manifest_bytes.as_bytes(), 128 * 1024 * 1024);
    assert_eq!(chunks.rules.len(), 2);
    assert_eq!(chunks.rules[0].path, "media/");
    assert_eq!(chunks.rules[0].protection, ChunkProtection::Mirror2);
    assert_eq!(chunks.rules[1].protection, ChunkProtection::Single);
    // the same protection lands on the pool the engine reads: one policy, no
    // second translation of the document's defaults or rules
    let model = pool.to_pool().unwrap();
    assert_eq!(model.protection.protection, ChunkProtection::Mirror2);
    assert_eq!(model.protection.rules.len(), 2);
    assert_eq!(model.protection.rules[0].path, "media/");
    assert_eq!(
        model.protection.rules[0].protection,
        ChunkProtection::Mirror2
    );
    assert_eq!(model.protection.rules[1].path, "cold/");
    assert_eq!(
        model.protection.rules[1].protection,
        ChunkProtection::Single
    );
    assert_eq!(
        model.resolve_protection(Some("media/clip.mkv")),
        ChunkProtection::Mirror2
    );
    assert_eq!(
        model.resolve_protection(Some("cold/a.bin")),
        ChunkProtection::Single
    );
    assert_eq!(
        model.resolve_protection(Some("other/a.bin")),
        ChunkProtection::Mirror2
    );

    let serialized = config.to_toml_string().unwrap();
    let reparsed = Config::from_toml_str(&serialized).unwrap();
    assert_eq!(
        reparsed, config,
        "a chunk document has to survive a rewrite"
    );
}

#[test]
fn a_rule_under_the_control_prefix_is_refused_by_the_pool_validator() {
    let text = with_section(
        r#"[pool.chunks]

[[pool.chunks.rules]]
path = ".s3drive/"
protection = "single""#,
    );
    let message = refusal(&text);
    assert_names(&message, "pool.chunks.rules.0.path");
    assert_names(&message, "reserved");
    assert_names(&message, ".s3drive/");
}

#[test]
fn all_five_chunk_size_profiles_load_and_other_sizes_are_refused() {
    for size in ["4MiB", "8MiB", "16MiB", "32MiB", "64MiB"] {
        let text = with_section(&format!("[pool.chunks]\nchunk_size = \"{size}\""));
        assert!(Config::from_toml_str(&text).is_ok(), "{size} must load");
    }
    for size in ["1MiB", "12MiB", "128MiB", "16000000B"] {
        let text = with_section(&format!("[pool.chunks]\nchunk_size = \"{size}\""));
        let message = refusal(&text);
        assert_names(&message, "pool.chunks.chunk_size");
        assert_names(&message, "64MiB");
    }
}

#[test]
fn protection_needs_the_declared_domains_among_write_eligible_members() {
    // one member: mirror-2 and ec-4-2 cannot be satisfied
    for (protection, needed) in [("mirror-2", "2"), ("ec-4-2", "6")] {
        let text = with_section(&format!("[pool.chunks]\nprotection = \"{protection}\""));
        let message = refusal(&text);
        assert_names(&message, "pool.chunks.protection");
        assert_names(&message, "failure domains");
        assert_names(&message, "declared");
        assert_names(&message, needed);
    }

    // two members derived from the same provider are still one domain
    let same_provider = document_with_domains(1, "[pool.chunks]\nprotection = \"mirror-2\"")
        .replace("failure_domain = \"named:d0\"\n", "")
        + "\n[[pool.members]]\nid = \"m1\"\nprovider = \"s3\"\n\
           endpoint = \"https://s3-1.example.com\"\nbucket = \"bucket-1\"\n\
           capacity_limit = \"100GB\"\n\n[pool.members.capabilities]\n\
           conditional_writes = \"confirmed\"\n";
    let message = refusal(&same_provider);
    assert_names(&message, "pool.chunks.protection");

    // two declared domains satisfy mirror-2; six satisfy ec-4-2
    assert!(
        Config::from_toml_str(&document_with_domains(
            2,
            "[pool.chunks]\nprotection = \"mirror-2\""
        ))
        .is_ok()
    );
    assert!(
        Config::from_toml_str(&document_with_domains(
            6,
            "[pool.chunks]\nprotection = \"ec-4-2\""
        ))
        .is_ok()
    );
    let five = refusal(&document_with_domains(
        5,
        "[pool.chunks]\nprotection = \"ec-4-2\"",
    ));
    assert_names(&five, "pool.chunks.protection");
    assert_names(&five, "6");
}

#[test]
fn a_member_that_takes_no_writes_does_not_count_as_a_domain() {
    let text = format!(
        "{}\n[[pool.members]]\nid = \"r2\"\nprovider = \"r2\"\n\
         endpoint = \"https://r2.example.com\"\nbucket = \"bucket-r2\"\n\
         capacity_limit = \"100GB\"\nfailure_domain = \"named:r2\"\n\n\
         [pool.members.capabilities]\nconditional_writes = \"unavailable\"\n",
        with_section("[pool.chunks]\nprotection = \"mirror-2\"")
    );
    let message = refusal(&text);
    assert_names(&message, "pool.chunks.protection");
}

#[test]
fn rule_protection_is_checked_and_names_the_rule() {
    let text = document_with_domains(
        2,
        r#"[pool.chunks]

[[pool.chunks.rules]]
path = "media/"
protection = "ec-4-2""#,
    );
    let message = refusal(&text);
    assert_names(&message, "pool.chunks.rules.0.protection");
    assert_names(&message, "6");
}

#[test]
fn numeric_ranges_are_enforced_and_boundaries_load() {
    let bad = [
        ("block_cache_mb = 4097", "pool.chunks.block_cache_mb"),
        ("read_concurrency = 0", "pool.chunks.read_concurrency"),
        ("read_concurrency = 17", "pool.chunks.read_concurrency"),
        ("write_concurrency = 0", "pool.chunks.write_concurrency"),
        ("write_concurrency = 9", "pool.chunks.write_concurrency"),
        ("gc_grace_hours = 721", "pool.chunks.gc_grace_hours"),
        (
            "max_manifest_bytes = \"512KiB\"",
            "pool.chunks.max_manifest_bytes",
        ),
        (
            "max_manifest_bytes = \"512MiB\"",
            "pool.chunks.max_manifest_bytes",
        ),
    ];
    for (key, field) in bad {
        let message = refusal(&with_section(&format!("[pool.chunks]\n{key}")));
        assert_names(&message, field);
    }
    let good = r#"[pool.chunks]
block_cache_mb = 0
read_concurrency = 16
write_concurrency = 8
gc_grace_hours = 0
max_manifest_bytes = "1MiB""#;
    assert!(Config::from_toml_str(&with_section(good)).is_ok());
    let high = r#"[pool.chunks]
block_cache_mb = 4096
read_concurrency = 1
write_concurrency = 1
gc_grace_hours = 720
max_manifest_bytes = "256MiB""#;
    assert!(Config::from_toml_str(&with_section(high)).is_ok());
}

#[test]
fn unknown_keys_including_enabled_are_refused() {
    let message = refusal(&with_section("[pool.chunks]\nenabled = true"));
    assert_names(&message, "enabled");
    let message = refusal(&with_section("[pool.chunks]\nturbo = true"));
    assert_names(&message, "turbo");
    let message = refusal(&with_section(
        "[pool.chunks]\n\n[[pool.chunks.rules]]\npath = \"media/\"\nprotection = \"single\"\n\
         copies = 2",
    ));
    assert_names(&message, "copies");
}

#[test]
fn dedup_accepts_only_off_or_pool() {
    assert!(Config::from_toml_str(&with_section("[pool.chunks]\ndedup = \"off\"")).is_ok());
    assert!(Config::from_toml_str(&with_section("[pool.chunks]\ndedup = \"pool\"")).is_ok());
    let message = refusal(&with_section("[pool.chunks]\ndedup = \"global\""));
    assert_names(&message, "dedup");
}

#[test]
fn rule_paths_are_normalized_unique_and_never_globs() {
    for path in [
        "media*",
        "media?/",
        "/media/",
        "../media/",
        "media",
        "a\\b/",
    ] {
        let text = with_section(&format!(
            "[pool.chunks]\n\n[[pool.chunks.rules]]\npath = '{path}'\nprotection = \"single\""
        ));
        let message = refusal(&text);
        assert_names(&message, "pool.chunks.rules.0.path");
    }
    let duplicate = with_section(
        r#"[pool.chunks]

[[pool.chunks.rules]]
path = "media/"
protection = "single"

[[pool.chunks.rules]]
path = "media/"
protection = "single""#,
    );
    let message = refusal(&duplicate);
    assert_names(&message, "pool.chunks.rules.1.path");
    assert_names(&message, "media/");
}

#[test]
fn removed_replication_and_attach_are_refused_with_hints() {
    let replication = refusal(&with_section("[pool.replication]\ndefault_copies = 1"));
    assert_names(&replication, "pool.replication");
    assert_names(&replication, "removed");
    assert_names(&replication, "[pool.chunks].protection");

    let rules = refusal(&with_section(
        "[[pool.replication.rules]]\npath = \"important/\"\ncopies = 2",
    ));
    assert_names(&rules, "pool.replication");
    assert_names(&rules, "removed");

    let attach = refusal(&BASE.replace(
        "capacity_limit = \"100GB\"",
        "capacity_limit = \"100GB\"\nmode = \"attach\"\nprefix = \"legacy\"",
    ));
    assert_names(&attach, "attach");
    assert_names(&attach, "removed");
    assert_names(&attach, "mode = \"import\"");
    assert_names(&attach, "s3drive pool import");
}
