//! The `[pool]` document, as a user writes it.
//!
//! One test per row of the refused-key table, because a refusal
//! nobody pinned is a refusal that quietly turns into "parsed and ignored". Every
//! one of them asserts the *document path* in the message: the person reading it
//! has to find the line.

#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

use std::path::Path;
use std::sync::Mutex;

use s3drive_config::{
    Addressing, CapabilityState, Config, ConsistencyMode, Micros, OnConflict, PoolConfig,
    UsageSource,
};
use s3drive_pool::{CapacityMode as PoolCapacityMode, MemberId, MemberMode, SpreadAxis, Strategy};

/// A valid one-member pool. Every refusal test carries exactly one mistake on top
/// of this, so the error it gets is that mistake.
const MINIMAL: &str = r#"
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

/// The document with one more key in the `[pool]` table.
fn with_pool_key(key: &str) -> String {
    MINIMAL.replace(
        "drive_letter = \"P:\"",
        &format!("drive_letter = \"P:\"\n{key}"),
    )
}

/// The document with a whole extra table before `[pool.metadata]`, which is
/// where the `[pool.<section>]` tables belong.
fn with_section(section: &str) -> String {
    MINIMAL.replace("[pool.metadata]", &format!("{section}\n\n[pool.metadata]"))
}

/// The document with extra keys on its one member.
fn with_member_key(key: &str) -> String {
    MINIMAL.replace(
        "capacity_limit = \"100GB\"",
        &format!("capacity_limit = \"100GB\"\n{key}"),
    )
}

/// The document plus another member table.
fn with_member(extra: &str) -> String {
    format!("{MINIMAL}\n{extra}")
}

fn refusal(text: &str) -> String {
    match Config::from_toml_str(text) {
        Ok(config) => panic!("expected a refusal, got {config:?}"),
        Err(error) => error.to_string(),
    }
}

fn assert_names(message: &str, expected: &str) {
    assert!(
        message.contains(expected),
        "the refusal must name {expected:?}: {message}"
    );
}

/// The document a pool is written with: every section, three members, both rule
/// tables, capabilities, usage and cost.
const FULL: &str = r#"
[global]
log_level = "info"

[pool]
name = "production"
drive_letter = "P:"
enabled = true
consistency = "exclusive"

[pool.capacity]
mode = "quota"
allow_overcommit = false

[pool.placement]
default = "balanced"
spread = "capacity"

[pool.chunks]
protection = "mirror-2"

[[pool.chunks.rules]]
path = "media/"
protection = "single"

[pool.metadata]
member = "aws-primary"
journal = true
snapshots = true
snapshot_every_mutations = 5000

[[pool.rules]]
path = "projects/"
strategy = "affinity"
backend = "r2-primary"

[[pool.rules]]
path = "archive/"
strategy = "cost-aware"

[[pool.members]]
id = "aws-primary"
provider = "s3"
endpoint = "https://s3.eu-central-1.amazonaws.com"
region = "eu-central-1"
bucket = "projects"
prefix = "s3drive"
mode = "managed"
weight = 1
capacity_limit = "500GB"
failure_domain = "provider:aws"
addressing = "auto"
use_installer_credentials = true
credentials_file = "C:\\ProgramData\\S3Drive\\credentials\\aws-primary.dpapi"

[pool.members.capabilities]
conditional_writes = "confirmed"
conditional_complete = "confirmed"
multipart = "confirmed"
checksums = ["sha256"]

[pool.members.usage]
source = "cloudwatch"

[pool.members.cost]
storage_per_gib_month = 0.023
class_a_per_1k = 0.005
class_b_per_1k = 0.0004
egress_per_gib = 0.0
currency = "USD"

[[pool.members]]
id = "r2-primary"
provider = "r2"
endpoint = "https://account.r2.cloudflarestorage.com"
region = "auto"
bucket = "archive-bucket"
prefix = ""
mode = "managed"
weight = 2
capacity_limit = "2TB"
failure_domain = "provider:r2"

[pool.members.capabilities]
conditional_writes = "confirmed"

[pool.members.usage]
source = "r2-graphql"

[[pool.members]]
id = "lan-minio"
provider = "minio"
endpoint = "https://192.168.1.20:9000"
region = "auto"
bucket = "cold-store"
prefix = "pool"
mode = "managed"
weight = 1
capacity_limit = "80GB"
failure_domain = "named:cold"
addressing = "path"
allow_private_addresses = true

[pool.members.capabilities]
conditional_writes = "unavailable"
multipart = "unavailable"

[pool.members.usage]
source = "minio-admin"

[pool.members.cost]
storage_per_gib_month = 0.0
"#;

#[test]
fn the_whole_document_parses_and_becomes_a_pool() {
    let config = Config::from_toml_str(FULL).unwrap();
    let pool_config = config.pool.as_ref().expect("the document has a [pool]");

    // the document, as written
    assert_eq!(pool_config.name, "production");
    assert_eq!(pool_config.drive_letter, "P:");
    assert!(pool_config.enabled);
    assert_eq!(pool_config.consistency, ConsistencyMode::Exclusive);
    assert_eq!(pool_config.members.len(), 3);
    let minio = pool_config.member("lan-minio").unwrap();
    assert_eq!(minio.mode, MemberMode::Managed);
    assert_eq!(minio.addressing, Addressing::Path);
    assert!(minio.allow_private_addresses);
    assert_eq!(minio.usage.source, UsageSource::MinioAdmin);
    assert_eq!(minio.cost.storage_per_gib_month, Micros(0));
    let aws = pool_config.member("aws-primary").unwrap();
    assert_eq!(
        aws.credentials_file.as_deref(),
        Some(Path::new(
            "C:\\ProgramData\\S3Drive\\credentials\\aws-primary.dpapi"
        ))
    );
    assert_eq!(aws.cost.storage_per_gib_month, Micros(23_000));
    assert_eq!(
        aws.cost.currency.as_str(),
        "USD",
        "money is rounded once, at the boundary"
    );

    // and as the pool crate sees it
    let pool = pool_config.to_pool().unwrap();
    assert_eq!(pool.id.as_str(), "production");
    assert_eq!(pool.members.len(), 3);
    assert_eq!(pool.capacity.mode, PoolCapacityMode::Quota);
    assert_eq!(pool.placement.default_strategy, Strategy::Balanced);
    assert_eq!(pool.placement.spread, SpreadAxis::Capacity);
    assert_eq!(pool.placement.rules.len(), 2);
    assert_eq!(
        pool.protection.protection,
        s3drive_pool::Protection::Mirror2
    );
    assert_eq!(pool.protection.rules.len(), 1);
    assert_eq!(pool.protection.rules[0].path, "media/");
    assert_eq!(
        pool.protection.rules[0].protection,
        s3drive_pool::Protection::Single
    );
    assert_eq!(
        pool.resolve_protection(Some("media/clip.mp4")),
        s3drive_pool::Protection::Single
    );
    assert_eq!(
        pool.resolve_protection(Some("other/clip.mp4")),
        s3drive_pool::Protection::Mirror2
    );
    assert_eq!(
        pool.metadata.control_member.as_str(),
        "aws-primary",
        "the control member is what `[pool.metadata] member` names"
    );
    assert_eq!(pool.metadata.snapshot_every_ops, 5_000);
    // the pool crate re-derives the domain label from the provider unless the
    // document states one
    let r2 = pool
        .members
        .by_id(&MemberId::new("r2-primary").unwrap())
        .unwrap();
    assert_eq!(r2.failure_domain_key(), "provider:r2");
    assert_eq!(
        r2.cost.storage_per_gib_month_micros, 0,
        "a member with no price states none"
    );
    assert_eq!(r2.capacity_limit, Some(2 * 1000u64.pow(4)));
    // a member that cannot honour a condition holds data but takes no pieces
    let minio = pool
        .members
        .by_id(&MemberId::new("lan-minio").unwrap())
        .unwrap();
    assert!(!minio.is_write_capable());
    assert!(
        !minio.supports_multipart,
        "multipart = unavailable means so"
    );
    assert_eq!(
        minio.prefix, "pool/",
        "prefixes are normalized on the way in"
    );
}

#[test]
fn the_document_round_trips_through_toml() {
    let config = Config::from_toml_str(FULL).unwrap();
    let text = config.to_toml_string().unwrap();
    let reparsed = Config::from_toml_str(&text).unwrap();
    assert_eq!(reparsed, config, "a pool document has to survive a rewrite");
    // the price that crossed the boundary as a decimal crosses it as one
    assert!(text.contains("0.023"), "{text}");
}

#[test]
fn a_document_without_a_pool_keeps_loading() {
    let config = Config::from_toml_str("").unwrap();
    assert!(config.pool.is_none());
    assert_eq!(config, Config::default());

    let with_mount = r#"
[mounts.work]
endpoint = "https://s3.example.com"
bucket = "b"
namespace = "native"
"#;
    let config = Config::from_toml_str(with_mount).unwrap();
    assert!(config.pool.is_none());
    assert_eq!(config.mounts.len(), 1);
}

// ---------------------------------------------------------------- refused keys

/// `[pool] namespace` — a pool is catalog-addressed, so any value is refused.
#[test]
fn refused_pool_namespace() {
    for value in ["\"managed\"", "\"native\""] {
        let message = refusal(&with_pool_key(&format!("namespace = {value}")));
        assert_names(&message, "pool.namespace");
        assert_names(&message, "catalog");
    }
}

/// `[pool] consistency = "optimistic"` — a managed namespace has one writer.
#[test]
fn refused_optimistic_consistency() {
    let message = refusal(&with_pool_key("consistency = \"optimistic\""));
    assert_names(&message, "pool.consistency");
    assert_names(&message, "exclusive");
    assert_names(&message, "readonly");
}

/// `[pool] volume_size` — the total comes from the capacity mode.
#[test]
fn refused_volume_size() {
    let message = refusal(&with_pool_key("volume_size = \"1TB\""));
    assert_names(&message, "pool.volume_size");
    assert_names(&message, "[pool.capacity] limit");
}

/// `[pool.capacity] limit` outside virtual mode — a knob nothing reads.
#[test]
fn refused_capacity_limit_outside_virtual() {
    let message = refusal(&with_section("[pool.capacity]\nlimit = \"1TB\""));
    assert_names(&message, "pool.capacity.limit");
    assert_names(&message, "virtual");

    // inside its own mode it is the total, and it loads
    let virtual_pool = with_section("[pool.capacity]\nmode = \"virtual\"\nlimit = \"90GB\"");
    assert!(Config::from_toml_str(&virtual_pool).is_ok());
}

/// `[pool.capacity] mode = "provider"` with a member that states no total.
#[test]
fn refused_provider_mode_without_a_provider_total() {
    let message = refusal(&with_section("[pool.capacity]\nmode = \"provider\""));
    assert_names(&message, "pool.members.aws.provider");
    assert_names(&message, "quota");

    // the one provider that states a bucket total is allowed to
    let minio = with_section("[pool.capacity]\nmode = \"provider\"")
        .replace("provider = \"s3\"", "provider = \"minio\"");
    assert!(Config::from_toml_str(&minio).is_ok());
}

/// `[pool.capacity] allow_overcommit = true` outside virtual mode.
#[test]
fn refused_allow_overcommit_outside_virtual() {
    let message = refusal(&with_section("[pool.capacity]\nallow_overcommit = true"));
    assert_names(&message, "pool.capacity.allow_overcommit");
}

/// A virtual limit above what the members declare, without saying so out loud.
#[test]
fn refused_virtual_limit_above_the_members() {
    let message = refusal(&with_section(
        "[pool.capacity]\nmode = \"virtual\"\nlimit = \"1PB\"",
    ));
    assert_names(&message, "pool.capacity.allow_overcommit");

    // saying so out loud is what the key is for
    let overcommitted = with_section(
        "[pool.capacity]\nmode = \"virtual\"\nlimit = \"1PB\"\nallow_overcommit = true",
    );
    assert!(Config::from_toml_str(&overcommitted).is_ok());
}

/// `[pool.metadata] member` naming nobody.
#[test]
fn refused_metadata_member_naming_nobody() {
    let message = refusal(&MINIMAL.replace("member = \"aws\"", "member = \"nobody\""));
    assert_names(&message, "pool.metadata.member");
    assert_names(&message, "nobody");
}

/// `[pool.metadata] journal = false` / `snapshots = false` — the catalog would
/// have no off-machine recovery.
#[test]
fn refused_metadata_journal_and_snapshots_off() {
    for key in ["journal = false", "snapshots = false"] {
        let message =
            refusal(&MINIMAL.replace("member = \"aws\"", &format!("member = \"aws\"\n{key}")));
        assert_names(&message, "pool.metadata");
        assert_names(&message, "recovery");
    }
}

/// `[pool.metadata] prefix` — the control prefix is the pool's reserved prefix,
/// not a per-document setting, so the key does not exist.
#[test]
fn refused_metadata_prefix() {
    let message = refusal(&MINIMAL.replace(
        "member = \"aws\"",
        "member = \"aws\"\nprefix = \".s3drive/pool\"",
    ));
    assert_names(&message, "prefix");
}

/// Duplicate `[[pool.members]] id` — ids are the catalog key.
#[test]
fn refused_duplicate_member_id() {
    let message = refusal(&with_member(
        "[[pool.members]]\nid = \"aws\"\nprovider = \"r2\"\n\
         endpoint = \"https://r2.example.com\"\nbucket = \"other\"\n\
         capacity_limit = \"1GB\"\n",
    ));
    assert_names(&message, "pool.members");
    assert_names(&message, "aws");
}

/// Duplicate `(endpoint, bucket, prefix)` — one member is one namespace.
#[test]
fn refused_duplicate_location() {
    let message = refusal(&with_member(
        "[[pool.members]]\nid = \"aws-copy\"\nprovider = \"s3\"\n\
         endpoint = \"https://s3.example.com\"\nbucket = \"projects\"\n\
         capacity_limit = \"1GB\"\n",
    ));
    assert_names(&message, "pool.members");
}

/// Overlapping (nested) `prefix` on one `(endpoint, bucket)` is not two
/// namespaces: one member would see the other's control and data keys. Every
/// prefix has to be disjoint, and the refusal names the nested member's key.
#[test]
fn refused_overlapping_member_prefixes() {
    let nested = r#"
[pool]
name = "production"
drive_letter = "P:"

[pool.metadata]
member = "aws-a"

[[pool.members]]
id = "aws-a"
provider = "s3"
endpoint = "https://s3.example.com"
bucket = "projects"
prefix = "data/"
capacity_limit = "100GB"

[pool.members.capabilities]
conditional_writes = "confirmed"

[[pool.members]]
id = "aws-b"
provider = "s3"
endpoint = "https://s3.example.com"
bucket = "projects"
prefix = "data/aws/"
capacity_limit = "100GB"

[pool.members.capabilities]
conditional_writes = "confirmed"
"#;
    let message = refusal(nested);
    assert_names(&message, "pool.members.aws-b.prefix");
    assert_names(&message, "aws-a");
    assert_names(&message, "aws-b");
    assert_names(&message, "disjoint");

    // a trailing slash is normalized before the comparison: "data" and "data/aws/"
    // are the same overlap as "data/"
    let unnormalized = nested.replace("prefix = \"data/\"", "prefix = \"data\"");
    let message = refusal(&unnormalized);
    assert_names(&message, "pool.members.aws-b.prefix");
    assert_names(&message, "disjoint");

    // the bucket root overlaps every prefix on that bucket
    let root = nested.replace("prefix = \"data/\"", "prefix = \"\"");
    let message = refusal(&root);
    assert_names(&message, "disjoint");
}

/// Disjoint prefixes on one bucket and the same prefix on another bucket or
/// endpoint are separate namespaces and load cleanly.
#[test]
fn disjoint_prefixes_and_other_places_are_accepted() {
    let base = r#"
[pool]
name = "production"
drive_letter = "P:"

[pool.metadata]
member = "aws-a"

[[pool.members]]
id = "aws-a"
provider = "s3"
endpoint = "https://s3.example.com"
bucket = "projects"
prefix = "data/a/"
capacity_limit = "100GB"

[pool.members.capabilities]
conditional_writes = "confirmed"

[[pool.members]]
id = "aws-b"
provider = "s3"
endpoint = "https://s3.example.com"
bucket = "projects"
prefix = "data/b/"
capacity_limit = "100GB"

[pool.members.capabilities]
conditional_writes = "confirmed"
"#;
    let config = Config::from_toml_str(base).unwrap();
    assert_eq!(config.pool.unwrap().members.len(), 2);

    let other_bucket = base.replace(
        "bucket = \"projects\"\nprefix = \"data/b/\"",
        "bucket = \"other\"\nprefix = \"data/a/\"",
    );
    assert!(Config::from_toml_str(&other_bucket).is_ok());

    let other_endpoint = base.replace(
        "endpoint = \"https://s3.example.com\"\nbucket = \"projects\"\nprefix = \"data/b/\"",
        "endpoint = \"https://s3b.example.com\"\nbucket = \"projects\"\nprefix = \"data/a/\"",
    );
    assert!(Config::from_toml_str(&other_endpoint).is_ok());
}

/// `[pool.replication]` and `[[pool.replication.rules]]` were removed with the
/// whole-object model: the refusal has to name the key and the replacement.
#[test]
fn refused_removed_replication_section_names_the_replacement() {
    let message = refusal(&with_section("[pool.replication]\ndefault_copies = 2"));
    assert_names(&message, "pool.replication");
    assert_names(&message, "removed");
    assert_names(&message, "[pool.chunks].protection");
    assert_names(&message, "[[pool.chunks.rules]]");
    assert_names(&message, "default_copies");
    assert_names(&message, "mirror-2");

    let message = refusal(&with_section(
        "[[pool.replication.rules]]\npath = \"important/\"\ncopies = 2",
    ));
    assert_names(&message, "pool.replication");
    assert_names(&message, "pool.chunks");
    assert_names(&message, "removed");
}

/// `mode = "attach"` is removed too, and the refusal says what to use instead.
#[test]
fn refused_attach_mode_names_the_replacement() {
    let message = refusal(&with_member_key("mode = \"attach\""));
    assert_names(&message, "attach");
    assert_names(&message, "removed");
    assert_names(&message, "mode = \"import\"");
    assert_names(&message, "s3drive pool import");
}

/// Affinity without a target is a typo, and the message names the rule.
#[test]
fn refused_affinity_without_backend() {
    let message = refusal(&with_member(
        "[[pool.rules]]\npath = \"archive/\"\nstrategy = \"affinity\"\n",
    ));
    assert_names(&message, "pool.rules.0.backend");
}

/// Affinity naming a member this pool does not have.
#[test]
fn refused_affinity_naming_a_stranger() {
    let message = refusal(&with_member(
        "[[pool.rules]]\npath = \"archive/\"\nstrategy = \"affinity\"\nbackend = \"nope\"\n",
    ));
    assert_names(&message, "pool.rules.0.backend");
    assert_names(&message, "nope");
}

/// A rule that names a member but is not an affinity rule.
#[test]
fn refused_backend_without_affinity() {
    let message = refusal(&with_member(
        "[[pool.rules]]\npath = \"archive/\"\nstrategy = \"balanced\"\nbackend = \"aws\"\n",
    ));
    assert_names(&message, "pool.rules.0.backend");
}

/// Two rules with one path: ambiguity, not "last one wins".
#[test]
fn refused_duplicate_rule_path() {
    let message = refusal(&with_member(
        "[[pool.rules]]\npath = \"archive/\"\nstrategy = \"balanced\"\n\
         [[pool.rules]]\npath = \"archive/\"\nstrategy = \"least-used\"\n",
    ));
    assert_names(&message, "pool.rules");
}

/// Rule paths that matching cannot survive: a glob (which would never match a
/// literal prefix), an absolute path, `..`, a backslash, and the un-normalized
/// form.
#[test]
fn refused_rule_path_shapes() {
    for path in [
        "arch*/",
        "arch?ve/",
        "/absolute/",
        "../outside/",
        "back\\slash/",
        "archive",
    ] {
        let message = refusal(&with_member(&format!(
            "[[pool.rules]]\npath = '{path}'\nstrategy = \"balanced\"\n"
        )));
        assert_names(&message, "pool.rules.0.path");
    }
}

/// `usage.source` that cannot report for its provider.
#[test]
fn refused_usage_source_for_the_wrong_provider() {
    let r2 = MINIMAL.replace("provider = \"s3\"", "provider = \"r2\"");
    let message = refusal(&format!(
        "{r2}\n[pool.members.usage]\nsource = \"cloudwatch\"\n"
    ));
    assert_names(&message, "pool.members.aws.usage.source");
    assert_names(&message, "r2-graphql");
}

/// `mode = "import"` with an empty prefix: one word must not adopt a whole
/// foreign bucket.
#[test]
fn refused_import_mode_without_a_prefix() {
    let message = refusal(&MINIMAL.replace("capacity_limit = \"100GB\"", "mode = \"import\""));
    assert_names(&message, "pool.members.aws.mode");
    assert_names(&message, "prefix");

    // the same mode with a prefix is a real instruction
    let with_prefix = MINIMAL.replace(
        "capacity_limit = \"100GB\"",
        "mode = \"import\"\nprefix = \"legacy\"",
    );
    assert!(Config::from_toml_str(&with_prefix).is_ok());
}

/// `[pool] name` equal to a `[mounts.<name>]` name.
#[test]
fn refused_pool_name_equal_to_a_mount() {
    let message = refusal(&format!(
        r#"
[mounts.production]
endpoint = "https://s3.example.com"
bucket = "b"
namespace = "native"
{MINIMAL}"#
    ));
    assert_names(&message, "pool.name");
    assert_names(&message, "production");
}

/// An unknown key anywhere inside `[pool]`. Every one of these is a setting this
/// build does not read: a volume's cache mode, deadlines, retry, multipart and
/// the rebalancer knobs live where the volume is configured, and a pool's
/// document does not have that table yet. The rebalancer's budget is a flag on
/// `pool rebalance`/`pool member drain` by design, so a `[pool.rebalancer]`
/// section stays a refused key rather than a table that parses and does nothing.
#[test]
fn refused_unknown_key_anywhere() {
    let pool_keys: [(&str, &str); 8] = [
        ("cache_mode = \"standard\"", "cache_mode"),
        ("dispatcher_threads = 8", "dispatcher_threads"),
        ("on_conflict = \"manual\"", "on_conflict"),
        ("unconditional_commits = true", "unconditional_commits"),
        ("retry = 5", "retry"),
        ("multipart = 5", "multipart"),
        ("deadlines = 5", "deadlines"),
        ("rebalancer = 5", "rebalancer"),
    ];
    for (key, named) in pool_keys {
        assert_names(&refusal(&with_pool_key(key)), named);
    }

    // a knob inside a section that does not have it
    assert_names(
        &refusal(&with_section("[pool.capacity]\nrefresh = 5")),
        "refresh",
    );

    // a secret on a member: the document holds a path, never a key
    assert_names(
        &refusal(&with_member_key("secret_key = \"AKIA\"")),
        "secret_key",
    );
}

/// The pool-wide reserve is a real key: it is read by the arithmetic, so the
/// document accepts it and reports it in bytes.
#[test]
fn the_capacity_reserve_reaches_the_section() {
    let text = with_section("[pool.capacity]\nreserve = \"1GiB\"");
    let config = Config::from_toml_str(&text).unwrap();
    let pool = config.pool.unwrap();
    assert_eq!(pool.capacity.reserve_bytes(), 1 << 30);
    assert_eq!(
        pool.capacity.mode,
        PoolCapacityMode::Quota,
        "a reserve does not change which mode states the total"
    );
}

/// `[pool]` present twice: TOML itself refuses it.
#[test]
fn refused_pool_table_twice() {
    let text = format!("{MINIMAL}\n[pool]\nname = \"again\"\n");
    assert!(Config::from_toml_str(&text).is_err());
}

/// `drive_letter` colliding with a mount's — one letter, one volume.
#[test]
fn refused_drive_letter_collision_with_a_mount() {
    let message = refusal(&format!(
        r#"
[mounts.work]
endpoint = "https://s3.example.com"
bucket = "b"
drive_letter = "P:"
namespace = "native"
{MINIMAL}"#
    ));
    assert_names(&message, "mounts");
    assert_names(&message, "P:");
}

// ------------------------------------------------------- the member's secrets

/// A member's credentials are a *path*. The key material is never in the
/// document, so the two ways of getting a path wrong are refused.
#[test]
fn credentials_are_a_path_and_a_relative_one_is_refused() {
    let message = refusal(&with_member_key("credentials_file = \"keys\\\\aws.dpapi\""));
    assert_names(&message, "pool.members.aws.credentials_file");
    assert_names(&message, "full path");

    // a path next to the switch that would not read it is a document arguing
    // with itself
    let switched_off = with_member_key(
        "use_installer_credentials = false\ncredentials_file = \"C:\\\\keys\\\\aws.dpapi\"",
    );
    assert_names(&refusal(&switched_off), "pool.members.aws.credentials_file");

    // and the honest shape loads
    assert!(Config::from_toml_str(MINIMAL).is_ok());
}

/// The endpoint policy is not re-implemented here: a member goes through the
/// pool crate's `HostPolicy`, so a metadata address or userinfo in the URL is
/// refused by the same code that will refuse it at request time.
#[test]
fn a_member_endpoint_is_judged_by_the_endpoint_policy() {
    for endpoint in [
        "https://169.254.169.254",
        "https://user:pass@s3.example.com",
        "http://s3.example.com",
        "https://10.0.0.5",
    ] {
        let message = refusal(&MINIMAL.replace("https://s3.example.com", endpoint));
        assert_names(&message, "pool.members.aws.endpoint");
    }

    // a LAN MinIO is a real scenario, and it says so out loud
    let lan = MINIMAL
        .replace("https://s3.example.com", "https://192.168.1.20:9000")
        .replace(
            "capacity_limit = \"100GB\"",
            "capacity_limit = \"100GB\"\nallow_private_addresses = true",
        );
    assert!(Config::from_toml_str(&lan).is_ok());

    // plain http is loopback-only, and only when the member says so
    let loopback = MINIMAL.replace("https://s3.example.com", "http://127.0.0.1:9000");
    assert_names(&refusal(&loopback), "pool.members.aws.endpoint");
    let loopback_allowed = loopback.replace(
        "capacity_limit = \"100GB\"",
        "capacity_limit = \"100GB\"\nallow_insecure = true",
    );
    assert!(Config::from_toml_str(&loopback_allowed).is_ok());
}

// ------------------------------------------------------------------- the shape

/// A pool needs an adapter-facing shape with no invented endpoint. Its size is
/// whatever the capacity mode can honestly claim, and a pool is always the
/// managed, case-insensitive volume.
#[test]
fn the_shape_carries_the_capacity_claim_and_nothing_from_a_mount() {
    let quota = Config::from_toml_str(MINIMAL).unwrap();
    let shape = quota.pool.as_ref().unwrap().shape();
    assert_eq!(shape.volume_size, 100 * 1000u64.pow(3));
    assert!(!shape.read_only);
    assert!(
        !shape.case_sensitive,
        "a pool is catalog-addressed, so lookups are not path lookups"
    );
    assert_eq!(shape.serial_scope, "production");
    assert_eq!(shape.serial_prefix, "");

    let virtual_pool = with_section("[pool.capacity]\nmode = \"virtual\"\nlimit = \"90GB\"");
    let config = Config::from_toml_str(&virtual_pool).unwrap();
    assert_eq!(
        config.pool.as_ref().unwrap().shape().volume_size,
        90_000_000_000
    );

    let minio = MINIMAL
        .replace("provider = \"s3\"", "provider = \"minio\"")
        .replace(
            "[pool.metadata]",
            "[pool.capacity]\nmode = \"provider\"\n\n[pool.metadata]",
        );
    let config = Config::from_toml_str(&minio).unwrap();
    assert_eq!(
        config.pool.as_ref().unwrap().shape().volume_size,
        0,
        "provider mode claims nothing; the ledger fills it in at mount"
    );

    let readonly = with_pool_key("consistency = \"readonly\"");
    let config = Config::from_toml_str(&readonly).unwrap();
    assert!(config.pool.as_ref().unwrap().shape().read_only);
}

// ------------------------------------------------------------- environment

/// `S3DRIVE_*` overrides reach mounts. A pool's member set is not an environment
/// decision: a variable that could re-point a member's endpoint would hand an
/// attacker the member's signature, which is the whole point of the endpoint
/// policy.
#[test]
fn environment_overrides_do_not_reach_the_pool() {
    static ENV: Mutex<()> = Mutex::new(());
    let guard = ENV.lock().unwrap_or_else(|poisoned| poisoned.into_inner());

    const NAMES: [&str; 8] = [
        "S3DRIVE_CAP_CONDITIONAL_WRITES",
        "S3DRIVE_CAP_CONDITIONAL_COMPLETE",
        "S3DRIVE_CAP_MULTIPART",
        "S3DRIVE_CAP_ADDRESSING",
        "S3DRIVE_CAP_CHECKSUMS",
        "S3DRIVE_UNCONDITIONAL_COMMITS",
        "S3DRIVE_USE_INSTALLER_CREDENTIALS",
        "S3DRIVE_CREDENTIALS_FILE",
    ];
    let clear = || {
        for name in NAMES {
            unsafe { std::env::remove_var(name) };
        }
    };
    clear();

    let document = format!(
        r#"
[mounts.work]
endpoint = "https://s3.example.com"
bucket = "b"
drive_letter = "W:"
namespace = "native"
{MINIMAL}"#
    );

    unsafe {
        std::env::set_var("S3DRIVE_CAP_CONDITIONAL_WRITES", "unavailable");
        std::env::set_var("S3DRIVE_CAP_MULTIPART", "unavailable");
        std::env::set_var("S3DRIVE_CAP_ADDRESSING", "path");
        std::env::set_var("S3DRIVE_CAP_CHECKSUMS", "crc32");
        std::env::set_var("S3DRIVE_CREDENTIALS_FILE", "C:\\elsewhere\\keys.dpapi");
    }
    let mut config = Config::from_toml_str(&document).unwrap();
    let result = config.apply_env_overrides();
    clear();
    drop(guard);
    result.unwrap();

    // the mount took every override — the variable path still works
    let mount = &config.mounts["work"];
    assert_eq!(
        mount.capabilities.conditional_writes,
        CapabilityState::Unavailable
    );
    assert_eq!(mount.capabilities.addressing, Addressing::Path);
    assert!(
        mount.use_installer_credentials,
        "the override reaches a mount, not only the pool"
    );
    assert_eq!(
        mount.credentials_file.as_deref(),
        Some(Path::new("C:\\elsewhere\\keys.dpapi"))
    );

    // the pool did not
    let pool: &PoolConfig = config.pool.as_ref().unwrap();
    let member = pool.member("aws").unwrap();
    assert_eq!(
        member.capabilities.conditional_writes,
        CapabilityState::Confirmed,
        "a pool member's profile is what the document and the probe say"
    );
    assert_eq!(
        member.capabilities.multipart,
        CapabilityState::Unknown,
        "the document said nothing about multipart, and the override did not reach it"
    );
    assert_eq!(member.addressing, Addressing::Auto);
    assert!(member.use_installer_credentials);
    assert_eq!(
        member.credentials_file, None,
        "a variable cannot point a member at another key file"
    );
}

/// One pool, one name: the two cross-document collisions are refused at load,
/// not at mount, and a pool that takes the default letter collides with a mount
/// that also took it.
#[test]
fn the_pool_takes_part_in_the_drive_letter_table() {
    let mount_only = r#"
[mounts.work]
endpoint = "https://s3.example.com"
bucket = "b"
namespace = "native"
"#;
    let config = Config::from_toml_str(mount_only).unwrap();
    assert!(config.pool.is_none());

    let both = format!(
        "{mount_only}{}",
        MINIMAL.replace("drive_letter = \"P:\"", "")
    );
    let message = refusal(&both);
    assert_names(&message, "mounts");
    assert_names(&message, "S:");

    // an unused letter and a distinct name load together
    let disjoint = format!(
        "{mount_only}{}",
        MINIMAL.replace("drive_letter = \"P:\"", "drive_letter = \"Q:\"")
    );
    let config = Config::from_toml_str(&disjoint).unwrap();
    assert_eq!(
        config.pool.as_ref().unwrap().normalized_drive_letter(),
        "Q:"
    );
    assert_eq!(config.mounts["work"].on_conflict, OnConflict::Manual);
    assert_eq!(
        config.pool.as_ref().unwrap().capacity.mode,
        PoolCapacityMode::Quota
    );
}
