//! Pool-level chunk policy and chunk key recognition through the public API.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_pool::{
    CHUNK_KEY_PREFIX, ChunkId, ConditionalWriteSupport, Endpoint, FailureDomain, HostPolicy,
    MemberId, MemberSet, MemberSpec, MetadataPolicy, Pool, PoolError, PoolId, Protection,
    ProtectionError, ProtectionPolicy, ProtectionRule, ProviderKind, chunk_object_key,
    parse_chunk_object_key,
};

fn member(id: &str, provider: ProviderKind, host: &str, bucket: &str) -> MemberSpec {
    let mut spec = MemberSpec::new(
        MemberId::new(id).unwrap(),
        provider,
        Endpoint::parse(host, &HostPolicy::strict()).unwrap(),
        "auto",
        bucket,
    )
    .unwrap();
    spec.conditional_writes = ConditionalWriteSupport::Confirmed;
    spec
}

fn pool_with(specs: Vec<MemberSpec>) -> Pool {
    let members = MemberSet::new(specs).unwrap();
    Pool::new(
        PoolId::new("production").unwrap(),
        members,
        MetadataPolicy::new(MemberId::new("aws").unwrap()),
    )
    .unwrap()
}

fn two_domains() -> Pool {
    pool_with(vec![
        member("aws", ProviderKind::S3, "https://s3.example.com", "one"),
        member("r2", ProviderKind::R2, "https://r2.example.com", "two"),
    ])
}

#[test]
fn a_document_without_protection_gets_the_single_default() {
    let pool = two_domains();
    assert_eq!(pool.protection, ProtectionPolicy::default());
    assert_eq!(pool.resolve_protection(None), Protection::Single);
    assert_eq!(
        pool.resolve_protection(Some("anything")),
        Protection::Single
    );

    let mut value = serde_json::to_value(&pool).unwrap();
    value.as_object_mut().unwrap().remove("protection");
    let loaded: Pool = serde_json::from_value(value).unwrap();
    assert_eq!(loaded.protection.protection, Protection::Single);
    assert!(loaded.protection.rules.is_empty());
}

#[test]
fn protection_rules_resolve_by_longest_prefix_from_the_pool() {
    let mut pool = two_domains();
    pool.protection = ProtectionPolicy {
        protection: Protection::Mirror2,
        rules: vec![
            ProtectionRule::new("media/", Protection::Single),
            ProtectionRule::new("media/raw/", Protection::Mirror2),
        ],
    };
    assert!(pool.validate().is_ok());
    assert_eq!(
        pool.resolve_protection(Some("media/clip.mp4")),
        Protection::Single
    );
    assert_eq!(
        pool.resolve_protection(Some("media/raw/a.bin")),
        Protection::Mirror2
    );
    assert_eq!(
        pool.resolve_protection(Some("docs/a.txt")),
        Protection::Mirror2
    );
    assert_eq!(pool.resolve_protection(None), Protection::Mirror2);

    let six: Vec<MemberSpec> = (0..6)
        .map(|index| {
            let id = if index == 0 {
                "aws".to_owned()
            } else {
                format!("m{index}")
            };
            let mut spec = member(
                &id,
                ProviderKind::S3,
                "https://s3.example.com",
                &format!("bucket-{index}"),
            );
            spec.failure_domain = Some(FailureDomain::Named(format!("d{index}")));
            spec
        })
        .collect();
    let mut big = pool_with(six);
    big.protection = ProtectionPolicy {
        protection: Protection::Single,
        rules: vec![ProtectionRule::new("media/raw/", Protection::Ec42)],
    };
    assert!(big.validate().is_ok());
    assert_eq!(
        big.resolve_protection(Some("media/raw/a.bin")),
        Protection::Ec42
    );
    assert_eq!(
        big.resolve_protection(Some("media/a.bin")),
        Protection::Single
    );
}

#[test]
fn a_protection_rule_cannot_claim_the_control_prefix() {
    let mut pool = two_domains();
    pool.protection = ProtectionPolicy {
        protection: Protection::Single,
        rules: vec![ProtectionRule::new(".s3drive/", Protection::Single)],
    };
    assert_eq!(
        pool.validate(),
        Err(PoolError::Protection(ProtectionError::RuleReserved {
            path: ".s3drive/".into(),
            prefix: ".s3drive/".into()
        }))
    );
}

#[test]
fn a_pool_short_of_declared_domains_is_refused() {
    let mut pool = two_domains();
    pool.protection = ProtectionPolicy::new(Protection::Mirror2);
    assert!(pool.validate().is_ok(), "two providers are two domains");

    pool.protection = ProtectionPolicy::new(Protection::Ec42);
    assert_eq!(
        pool.validate(),
        Err(PoolError::Protection(ProtectionError::Domains {
            protection: Protection::Ec42,
            needed: 6,
            available: 2
        }))
    );

    let one = pool_with(vec![member(
        "aws",
        ProviderKind::S3,
        "https://s3.example.com",
        "one",
    )]);
    let mut one = one;
    one.protection = ProtectionPolicy::new(Protection::Mirror2);
    assert_eq!(
        one.validate(),
        Err(PoolError::Protection(ProtectionError::Domains {
            protection: Protection::Mirror2,
            needed: 2,
            available: 1
        }))
    );
}

#[test]
fn chunk_keys_are_recognised_and_control_keys_are_not() {
    let pool = two_domains();
    let id = ChunkId::parse(&"ab".repeat(32)).unwrap();
    let raw = chunk_object_key(&id, None).unwrap();
    let shard = chunk_object_key(&id, Some(5)).unwrap();
    assert!(pool.is_chunk_key(raw.as_str()));
    assert!(pool.is_chunk_key(shard.as_str()));
    assert_eq!(
        parse_chunk_object_key(shard.as_str()).unwrap().shard,
        Some(5)
    );

    for not_chunk in [
        "s3drive/data/file",
        "s3drive/chunks",
        ".s3drive/chunks/r/ab/",
        ".s3drive/locks/exclusive.json",
        "objects/x",
        "",
    ] {
        assert!(!pool.is_chunk_key(not_chunk), "{not_chunk:?}");
    }

    let control = format!(".s3drive/chunks/r/ab/{}", id.to_hex());
    assert!(!pool.is_chunk_key(&control));
    assert!(pool.is_reserved(&control));
    assert!(!pool.is_reserved(raw.as_str()));
    assert!(CHUNK_KEY_PREFIX.starts_with("s3drive/"));
    let _ = FailureDomain::parse("provider:aws").unwrap();
}
