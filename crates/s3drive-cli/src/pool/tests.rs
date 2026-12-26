//! The `pool` read verbs against a fixture document and a fixture catalog: no
//! mount, no network.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::{Path, PathBuf};

use super::command::PoolCommand;
use super::fixtures::*;
use super::{Context, PoolError, run_report};

fn status(context: &Context, json: bool, verbose: bool) -> String {
    let report = run_report(
        context,
        PoolCommand::Status {
            name: None,
            json,
            verbose,
        },
    )
    .unwrap();
    report.text
}

#[test]
fn status_without_a_catalog_prints_words_not_zeroes() {
    let fixture = Fixture::new("status-bare");
    let context = fixture.document(&pool_document());
    let text = status(&context, false, false);
    assert!(text.contains("not created yet"), "{text}");
    assert!(text.contains("total 200.0 GiB"), "{text}");
    assert!(text.contains("not measured"), "{text}");
    assert!(
        text.contains("used not measured") || text.contains("not measured"),
        "{text}"
    );
    assert!(
        !text.contains("0 B"),
        "a zero would read as a measurement: {text}"
    );
}

/// The document is invalid and the message has to name the key a person edits.
#[test]
fn a_refused_pool_key_is_exit_20_and_names_the_key() {
    let fixture = Fixture::new("status-badkey");
    let document = pool_document().replace(
        "consistency = \"exclusive\"",
        "consistency = \"exclusive\"\nvolume_size = \"1TB\"",
    );
    let context = fixture.document(&document);
    let error = run_report(
        &context,
        PoolCommand::Status {
            name: None,
            json: false,
            verbose: false,
        },
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 20);
    assert!(error.to_string().contains("pool.volume_size"), "{error}");
}

/// Nothing in this tree resolves a mount: `pool status` on a document with no
/// pool says so and exits 1, and a name that is not the document's is refused.
#[test]
fn a_name_the_document_does_not_hold_is_refused() {
    let fixture = Fixture::new("names");
    let context = fixture.document(&pool_document());
    let error = run_report(
        &context,
        PoolCommand::Status {
            name: Some("archive".to_owned()),
            json: false,
            verbose: false,
        },
    )
    .unwrap_err();
    assert!(error.to_string().contains("prod"), "{error}");
    assert!(error.to_string().contains("archive"), "{error}");

    let bare = Fixture::new("names-bare");
    let context = bare.document(EMPTY_DOCUMENT);
    let error = run_report(
        &context,
        PoolCommand::Members {
            name: None,
            json: false,
        },
    )
    .unwrap_err();
    assert!(error.to_string().contains("no [pool] table"), "{error}");
}

/// The path a test writes to must be the one the verbs read.
#[test]
fn the_catalog_path_is_under_the_data_directory() {
    let context = Context {
        config_path: PathBuf::from("c.toml"),
        data_dir: PathBuf::from("d:/data"),
        now_ms: NOW,
    };
    assert_eq!(
        context.catalog_path("prod"),
        Path::new("d:/data")
            .join("pools")
            .join("prod")
            .join("catalog.db")
    );
}

/// Every refusal code is its own and none collides with an older outcome.
#[test]
fn the_pool_codes_are_their_own() {
    let mut seen = std::collections::HashSet::new();
    for code in [
        super::error::EXIT_POOL_DOCUMENT,
        super::error::EXIT_MEMBER_UNREACHABLE,
        super::error::EXIT_REFUSED_CAPACITY,
        super::error::EXIT_MEMBER_HOLDS_LOCATIONS,
        super::error::EXIT_CATALOG_DISAGREES,
        super::error::EXIT_INTEGRITY,
        super::error::EXIT_CHUNK_REFUSAL,
    ] {
        assert!(seen.insert(code), "{code} is claimed twice");
        assert!(
            ![
                crate::EXIT_FAILURE,
                crate::EXIT_ENGINE_NOT_LINKED,
                crate::EXIT_INCOMPLETE_STEPS,
                crate::probe::EXIT_PROFILE_UNPROVEN,
                2,
                0,
            ]
            .contains(&code),
            "{code} collides with an older outcome"
        );
    }
    for (error, code) in [
        (PoolError::Document("d".to_owned()), 20),
        (PoolError::MemberUnreachable("m".to_owned()), 21),
        (PoolError::RefusedForCapacity("c".to_owned()), 22),
        (PoolError::MemberHoldsLocations("l".to_owned()), 23),
        (PoolError::CatalogDisagrees("j".to_owned()), 24),
        (PoolError::Integrity("i".to_owned()), 25),
        (PoolError::ChunkRefusal("r".to_owned()), 26),
    ] {
        assert_eq!(error.exit_code(), code);
        assert_eq!(crate::error::CliError::from(error).exit_code(), code);
    }
}

/// A store verb that still talks the removed whole-object model is refused
/// with 26 and says nothing changed: never a fake success.
#[test]
fn a_verb_not_yet_on_chunks_is_refused_with_exit_26() {
    let fixture = Fixture::new("pending");
    let context = fixture.document(&pool_document());
    let error = run_report(
        &context,
        PoolCommand::Verify(super::command::VerifyArgs {
            name: "prod".to_owned(),
            member: None,
            sample: None,
            full: true,
            deep: false,
            json: false,
        }),
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 26, "{error}");
    assert!(error.to_string().contains("nothing was changed"), "{error}");
}
