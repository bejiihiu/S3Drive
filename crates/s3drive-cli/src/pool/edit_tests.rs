//! The document half of `pool`: `create`, `member add|update|remove|probe`, and
//! the surgical edit they all go through.
//!
//! A dry run has to write nothing, an invalid result has to be refused before the
//! file is touched, comments outside the region have to survive, and a member the
//! catalog still holds copies of has to be refused with its own exit code. The
//! fixtures live in `fixtures`.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_provider_s3::probe::{ProbeCheck, ProbeReport, ProbeRequest, ProbeState};

use s3drive_catalog::pool::{PoolCatalog, PoolMeta};
use s3drive_pool::MemberHealth;

use super::command::{CreateArgs, MemberArgs, MemberCommand, NewMember, ProbeArgs, UpdateArgs};
use super::fixtures::*;
use super::run_report;
use crate::pool::PoolCommand;

#[test]
fn create_writes_a_valid_pool_and_keeps_the_rest_of_the_document() {
    let fixture = Fixture::new("create");
    let context = fixture.document(EMPTY_DOCUMENT);

    let report = run_report(
        &context,
        PoolCommand::Create(Box::new(CreateArgs {
            name: "prod".to_owned(),
            drive_letter: "S:".to_owned(),
            consistency: "exclusive".to_owned(),
            control_member: None,
            chunk_size: None,
            protection: "single".to_owned(),
            dedup: "off".to_owned(),
            member: new_member("aws"),
        })),
    )
    .unwrap();
    assert!(report.text.contains("previous file is"), "{}", report.text);

    let written = fixture.text();
    assert!(
        written.contains("# the machine's own document"),
        "{written}"
    );
    assert!(
        written.contains("# where the working bucket was mounted"),
        "{written}"
    );
    assert!(written.contains("[pool]"), "{written}");
    // the previous file is next to it, byte for byte
    let backup = std::fs::read_to_string(fixture.dir.join("config.toml.bak")).unwrap();
    assert_eq!(backup, EMPTY_DOCUMENT);

    let parsed = s3drive_config::Config::from_toml_str(&written).unwrap();
    let pool = parsed.pool.unwrap();
    assert_eq!(pool.name, "prod");
    assert_eq!(
        pool.metadata.member, "aws",
        "the control member defaults to the first"
    );
    assert_eq!(pool.members.len(), 1);
    assert_eq!(parsed.mounts["work"].bucket, "assets");

    // and a second create is refused, not merged
    let error = run_report(
        &context,
        PoolCommand::Create(Box::new(CreateArgs {
            name: "other".to_owned(),
            drive_letter: "T:".to_owned(),
            consistency: "exclusive".to_owned(),
            control_member: None,
            chunk_size: None,
            protection: "single".to_owned(),
            dedup: "off".to_owned(),
            member: new_member("r2"),
        })),
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("already holds the pool"),
        "{error}"
    );
}

#[test]
fn an_optimistic_pool_is_refused_by_its_key() {
    let fixture = Fixture::new("create-optimistic");
    let context = fixture.document(EMPTY_DOCUMENT);
    let error = run_report(
        &context,
        PoolCommand::Create(Box::new(CreateArgs {
            name: "prod".to_owned(),
            drive_letter: "S:".to_owned(),
            consistency: "optimistic".to_owned(),
            control_member: None,
            chunk_size: None,
            protection: "single".to_owned(),
            dedup: "off".to_owned(),
            member: new_member("aws"),
        })),
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 20);
    assert!(error.to_string().contains("pool.consistency"), "{error}");
    assert_eq!(fixture.text(), EMPTY_DOCUMENT, "nothing was written");
}

#[test]
fn member_add_dry_run_touches_nothing_and_write_config_lands_it() {
    let fixture = Fixture::new("member-add");
    let context = fixture.document(&pool_document());
    let args = MemberArgs {
        pool: "prod".to_owned(),
        member: NewMember {
            id: "b2".to_owned(),
            provider: "b2".to_owned(),
            endpoint: "https://b2.example.com".to_owned(),
            bucket: "b2-bucket".to_owned(),
            ..new_member("b2")
        },
        write_config: false,
    };

    let dry = run_report(
        &context,
        PoolCommand::Member(MemberCommand::Add(Box::new(args.clone()))),
    )
    .unwrap()
    .text;
    assert!(dry.contains("nothing was written"), "{dry}");
    assert!(
        dry.contains("[[pool.members]]"),
        "the region it would write: {dry}"
    );
    assert_eq!(fixture.text(), pool_document(), "a dry run writes nothing");

    let written = run_report(
        &context,
        PoolCommand::Member(MemberCommand::Add(Box::new(MemberArgs {
            write_config: true,
            ..args
        }))),
    )
    .unwrap()
    .text;
    assert!(written.contains("+id = \"b2\""), "{written}");

    let parsed = s3drive_config::Config::from_toml_str(&fixture.text()).unwrap();
    let pool = parsed.pool.unwrap();
    assert_eq!(pool.members.len(), 3);
    assert_eq!(pool.members[2].id, "b2");
    // the comment above the pool survived the edit
    assert!(fixture.text().contains("# the pool this machine federates"));
    assert!(fixture.text().contains("# my own machine"));
}

#[test]
fn member_add_refuses_a_duplicate_id_by_its_key() {
    let fixture = Fixture::new("member-dup");
    let context = fixture.document(&pool_document());
    let error = run_report(
        &context,
        PoolCommand::Member(MemberCommand::Add(Box::new(MemberArgs {
            pool: "prod".to_owned(),
            member: new_member("aws"),
            write_config: true,
        }))),
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 20);
    assert!(error.to_string().contains("pool.members.aws"), "{error}");
}

#[test]
fn member_update_moves_only_what_it_was_given() {
    let fixture = Fixture::new("member-update");
    let context = fixture.document(&pool_document());
    run_report(
        &context,
        PoolCommand::Member(MemberCommand::Update(Box::new(UpdateArgs {
            pool: "prod".to_owned(),
            id: "r2".to_owned(),
            provider: None,
            endpoint: None,
            bucket: None,
            prefix: None,
            region: None,
            mode: None,
            capacity_limit: Some("250GiB".to_owned()),
            weight: Some(4),
            failure_domain: Some("named:cold".to_owned()),
            conditional_delete: None,
        }))),
    )
    .unwrap();

    let parsed = s3drive_config::Config::from_toml_str(&fixture.text()).unwrap();
    let r2 = &parsed.pool.unwrap().members[1];
    assert_eq!(r2.id, "r2");
    assert_eq!(r2.bucket, "r2-bucket", "untouched");
    assert_eq!(r2.weight, 4);
    assert_eq!(
        r2.capacity_limit.map(s3drive_config::ByteSize::as_bytes),
        Some(250 * GIB)
    );
    assert_eq!(
        r2.failure_domain.as_ref().map(|domain| domain.key()),
        Some("named:cold".to_owned())
    );
}

/// Removal is refused on the catalog's facts, not the document's opinion.
#[test]
fn removing_a_member_that_holds_copies_is_exit_23() {
    let fixture = Fixture::new("member-remove-held");
    let context = fixture.document(&pool_document());
    seed_chunk_catalog(&context);

    let error = run_report(
        &context,
        PoolCommand::Member(MemberCommand::Remove {
            pool: "prod".to_owned(),
            id: "r2".to_owned(),
        }),
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 23);
    assert!(error.to_string().contains("still holds 1 piece"), "{error}");
    assert!(error.to_string().contains("drain"), "{error}");
    assert_eq!(
        fixture.text(),
        pool_document(),
        "the document was left alone"
    );
}

#[test]
fn removing_a_member_with_no_copies_rewrites_the_document() {
    let fixture = Fixture::new("member-remove-free");
    let context = fixture.document(&pool_document());
    seed_chunk_catalog(&context);

    // b2 is in the document and holds nothing in the catalog
    run_report(
        &context,
        PoolCommand::Member(MemberCommand::Add(Box::new(MemberArgs {
            pool: "prod".to_owned(),
            member: NewMember {
                id: "b2".to_owned(),
                provider: "b2".to_owned(),
                endpoint: "https://b2.example.com".to_owned(),
                bucket: "b2-bucket".to_owned(),
                ..new_member("b2")
            },
            write_config: true,
        }))),
    )
    .unwrap();

    let report = run_report(
        &context,
        PoolCommand::Member(MemberCommand::Remove {
            pool: "prod".to_owned(),
            id: "b2".to_owned(),
        }),
    )
    .unwrap();
    assert!(report.text.contains("b2"), "{}", report.text);
    let parsed = s3drive_config::Config::from_toml_str(&fixture.text()).unwrap();
    assert_eq!(parsed.pool.unwrap().members.len(), 2);
}

/// The control member cannot be dropped while the pool still needs one.
#[test]
fn removing_the_only_control_member_is_refused_by_its_key() {
    let fixture = Fixture::new("member-remove-control");
    let context = fixture.document(&pool_document());
    let error = run_report(
        &context,
        PoolCommand::Member(MemberCommand::Remove {
            pool: "prod".to_owned(),
            id: "aws".to_owned(),
        }),
    )
    .unwrap_err();
    // no catalog here, so removal is allowed to try -- and the table refuses it
    assert_eq!(error.exit_code(), 20, "{error}");
    assert!(
        error.to_string().contains("pool.metadata.member") || error.to_string().contains("members"),
        "the key that has to change: {error}"
    );
}

#[test]
fn member_add_seals_the_keys_it_is_given_and_never_prints_them() {
    let fixture = Fixture::new("member-keys");
    let context = fixture.document(&pool_document());
    let keys = s3drive_credentials::Keys::new("AKIAEXAMPLEKEY", "top-secret-value");
    let sealed = super::member::add(
        &context,
        &MemberArgs {
            pool: "prod".to_owned(),
            member: NewMember {
                id: "b2".to_owned(),
                provider: "b2".to_owned(),
                endpoint: "https://b2.example.com".to_owned(),
                bucket: "b2-bucket".to_owned(),
                ..new_member("b2")
            },
            write_config: true,
        },
        Some(keys),
    )
    .unwrap();
    assert!(
        sealed.text.contains("sealed this member's keys"),
        "{}",
        sealed.text
    );
    assert!(
        !sealed.text.contains("top-secret-value"),
        "a secret in a report: {}",
        sealed.text
    );

    let path = s3drive_credentials::member_file_path(&context.data_dir, "b2").unwrap();
    let read =
        s3drive_credentials::read_member_file(&path, "b2", "https://b2.example.com").unwrap();
    assert_eq!(read.access_key(), "AKIAEXAMPLEKEY");
    let document = s3drive_config::Config::from_toml_str(&fixture.text()).unwrap();
    let member = document
        .pool
        .unwrap()
        .members
        .into_iter()
        .find(|member| member.id == "b2")
        .unwrap();
    assert_eq!(member.credentials_file.as_deref(), Some(path.as_path()));
}

// ---------------------------------------------------------------------------
// probe
// ---------------------------------------------------------------------------

fn measured(request: &ProbeRequest) -> Result<ProbeReport, String> {
    Ok(ProbeReport {
        endpoint: request.endpoint.clone(),
        bucket: request.bucket.clone(),
        prefix: request.prefix.clone(),
        conditional_writes: ProbeState::Confirmed,
        conditional_complete: ProbeState::Confirmed,
        conditional_delete: ProbeState::Unknown,
        multipart: ProbeState::Confirmed,
        checksums: Vec::new(),
        path_style: true,
        range_reads: true,
        checks: vec![ProbeCheck {
            step: "conditional create",
            outcome: s3drive_provider_s3::probe::Outcome::Passed,
            detail: "412 PreconditionFailed".to_owned(),
        }],
    })
}

#[test]
fn probe_records_what_a_member_answered() {
    let fixture = Fixture::new("probe-ok");
    let context = fixture.document(&pool_document());
    let report = super::member::probe(
        &context,
        &ProbeArgs {
            pool: "prod".to_owned(),
            id: Some("aws".to_owned()),
            write: false,
        },
        &measured,
    )
    .unwrap();
    assert!(
        report.text.contains("conditional writes confirmed"),
        "{}",
        report.text
    );
    let document = s3drive_config::Config::from_toml_str(&fixture.text()).unwrap();
    let member = &document.pool.unwrap().members[0];
    assert_eq!(
        member.capabilities.conditional_writes,
        s3drive_config::CapabilityState::Confirmed
    );
    // a read-only probe did not ask the delete question: nothing is claimed
    assert_eq!(
        member.capabilities.conditional_delete,
        s3drive_config::CapabilityState::Unknown
    );
}

/// A write probe records the measured conditional-delete answer; a read-only
/// probe leaves whatever answer the document already carries alone.
#[test]
fn a_probe_records_conditional_delete_only_when_it_was_measured() {
    let fixture = Fixture::new("probe-cdel");
    let context = fixture.document(&pool_document());
    let confirming_delete = |request: &ProbeRequest| {
        let mut report = measured(request)?;
        report.conditional_delete = ProbeState::Confirmed;
        Ok(report)
    };
    let write_args = ProbeArgs {
        pool: "prod".to_owned(),
        id: Some("aws".to_owned()),
        write: true,
    };
    let report = super::member::probe(&context, &write_args, &confirming_delete).unwrap();
    assert!(
        report.text.contains("conditional delete confirmed"),
        "{}",
        report.text
    );
    let document = s3drive_config::Config::from_toml_str(&fixture.text()).unwrap();
    assert_eq!(
        document.pool.unwrap().members[0]
            .capabilities
            .conditional_delete,
        s3drive_config::CapabilityState::Confirmed
    );

    // the read-only probe (answer unknown) keeps the recorded confirmed state
    let read_args = ProbeArgs {
        pool: "prod".to_owned(),
        id: Some("aws".to_owned()),
        write: false,
    };
    let again = super::member::probe(&context, &read_args, &measured).unwrap();
    assert!(
        !again.text.contains("conditional delete"),
        "an unasked question must not be printed as a result:\n{}",
        again.text
    );
    let document = s3drive_config::Config::from_toml_str(&fixture.text()).unwrap();
    assert_eq!(
        document.pool.unwrap().members[0]
            .capabilities
            .conditional_delete,
        s3drive_config::CapabilityState::Confirmed
    );
}

/// A member that does not answer leaves the document alone and exits 21.
#[test]
fn a_member_that_does_not_answer_is_exit_21() {
    let fixture = Fixture::new("probe-down");
    let context = fixture.document(&pool_document());
    let down = |_: &ProbeRequest| Err("connection refused".to_owned());
    let report = super::member::probe(
        &context,
        &ProbeArgs {
            pool: "prod".to_owned(),
            id: None,
            write: false,
        },
        &down,
    )
    .unwrap();
    assert_eq!(report.outcome.code(), 21);
    assert!(
        report.text.contains("connection refused"),
        "{}",
        report.text
    );
    assert!(
        report.text.contains("nothing was measured"),
        "{}",
        report.text
    );
    assert_eq!(
        fixture.text(),
        pool_document(),
        "no capabilities were recorded"
    );
}

/// `pool member probe` is the operator's way to bring a member back: a probe that
/// answers clears `offline` in the catalog, and one that does not sets it. Neither
/// touches a catalog that was never created.
#[test]
fn probe_restores_and_drops_a_members_health_in_the_catalog() {
    let fixture = Fixture::new("probe-health");
    let context = fixture.document(&pool_document());

    // a catalog exists (the pool was opened once) and aws was marked offline
    let document = s3drive_config::Config::from_toml_str(&pool_document()).unwrap();
    let pool = document.pool.unwrap().to_pool().unwrap();
    let path = context.catalog_path("prod");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut catalog = PoolCatalog::open(&path, PoolMeta::new("prod"), NOW).unwrap();
    catalog.sync_members(&pool.members, NOW).unwrap();
    catalog
        .set_health("aws", MemberHealth::Offline, NOW)
        .unwrap();

    let args = ProbeArgs {
        pool: "prod".to_owned(),
        id: Some("aws".to_owned()),
        write: false,
    };

    // a probe that answers brings it back
    super::member::probe(&context, &args, &measured).unwrap();
    assert_eq!(health_at(&path, "aws"), "healthy");

    // and one that does not answer takes it offline again
    let down = |_: &ProbeRequest| Err("connection refused".to_owned());
    super::member::probe(&context, &args, &down).unwrap();
    assert_eq!(health_at(&path, "aws"), "offline");
}

/// A member's health, read fresh from the catalog file the probe wrote to.
fn health_at(path: &std::path::Path, member: &str) -> String {
    PoolCatalog::open(path, PoolMeta::new("prod"), NOW)
        .unwrap()
        .member(member)
        .unwrap()
        .unwrap()
        .health
}
