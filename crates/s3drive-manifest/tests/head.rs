//! Strict head record JSON: exact shape, strict parse, version gate.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::MIB;
use s3drive_manifest::{FileRef, HEAD_FORMAT_VERSION, HeadRecord, ManifestError};

fn sample_head() -> HeadRecord {
    HeadRecord {
        format: HEAD_FORMAT_VERSION,
        epoch: "0194f1c2-3d4e-7f60-8a9b-0c1d2e3f4a5b".to_owned(),
        file_ref: FileRef::of_key("s3drive/data/hello.bin"),
        generation: 3,
        manifest_key: ".s3drive/chunks/manifests/abcdef/00000000000000000003.cbor".to_owned(),
        manifest_sha256: "a".repeat(64),
        size: 4 * MIB + 1234,
        chunk_size: 4 * MIB,
        deleted: false,
        committed_at_ms: 1_765_000_000_000,
    }
}

fn sample_json() -> String {
    String::from_utf8(sample_head().to_json().unwrap()).unwrap()
}

#[test]
fn head_json_is_compact_and_keeps_field_order() {
    let record = sample_head();
    let json = sample_json();
    let expected = format!(
        "{{\"format\":1,\"epoch\":\"{}\",\"file_ref\":\"{}\",\"generation\":3,\"manifest_key\":\"{}\",\"manifest_sha256\":\"{}\",\"size\":{},\"chunk_size\":{},\"deleted\":false,\"committed_at_ms\":1765000000000}}",
        record.epoch,
        record.file_ref.as_str(),
        record.manifest_key,
        record.manifest_sha256,
        record.size,
        record.chunk_size,
    );
    assert_eq!(json, expected);
    let back = HeadRecord::from_json(json.as_bytes()).unwrap();
    assert_eq!(back, record);
}

#[test]
fn deleted_head_roundtrips_with_and_without_carried_fields() {
    let mut deleted = sample_head();
    deleted.deleted = true;
    deleted.generation = 4;
    assert_eq!(
        HeadRecord::from_json(&deleted.to_json().unwrap()).unwrap(),
        deleted
    );

    // A tombstone built from scratch may leave the manifest fields empty and
    // the chunk size unset.
    let bare = HeadRecord {
        format: HEAD_FORMAT_VERSION,
        epoch: deleted.epoch.clone(),
        file_ref: deleted.file_ref.clone(),
        generation: 2,
        manifest_key: String::new(),
        manifest_sha256: String::new(),
        size: 0,
        chunk_size: 0,
        deleted: true,
        committed_at_ms: 0,
    };
    assert_eq!(
        HeadRecord::from_json(&bare.to_json().unwrap()).unwrap(),
        bare
    );
}

fn mutated(json: &str, from: &str, to: &str) -> String {
    let out = json.replace(from, to);
    assert_ne!(out, json, "replacement {from:?} did not apply");
    out
}

#[test]
fn unknown_field_is_refused() {
    let json = sample_json();
    let with_extra = format!("{},\"extra\":1}}", &json[..json.len() - 1]);
    let error = HeadRecord::from_json(with_extra.as_bytes()).unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");
}

#[test]
fn unknown_version_is_refused_by_number_even_with_unknown_fields() {
    let future = mutated(&sample_json(), "\"format\":1", "\"format\":2");
    let json = format!(
        "{},\"future_field\":{{\"nested\":[1,2,3]}}}}",
        &future[..future.len() - 1]
    );
    let error = HeadRecord::from_json(json.as_bytes()).unwrap_err();
    assert!(
        matches!(
            error,
            ManifestError::FormatTooNew {
                found: 2,
                supported: 1
            }
        ),
        "{error:?}"
    );

    let mut future = sample_head();
    future.format = 2;
    let error = future.to_json().unwrap_err();
    assert!(matches!(
        error,
        ManifestError::FormatTooNew { found: 2, .. }
    ));
}

#[test]
fn missing_or_duplicate_field_is_refused() {
    let json = sample_json();
    let missing = mutated(&json, ",\"size\":4195538", "");
    assert!(HeadRecord::from_json(missing.as_bytes()).is_err());

    let duplicate = mutated(
        &json,
        "\"deleted\":false",
        "\"deleted\":false,\"deleted\":true",
    );
    assert!(HeadRecord::from_json(duplicate.as_bytes()).is_err());
}

#[test]
fn trailing_data_and_empty_input_are_refused() {
    let mut bytes = sample_json().into_bytes();
    bytes.extend_from_slice(b"{}");
    assert!(HeadRecord::from_json(&bytes).is_err());

    let mut bytes = sample_json().into_bytes();
    bytes.extend_from_slice(b"x");
    assert!(HeadRecord::from_json(&bytes).is_err());

    assert!(HeadRecord::from_json(b"").is_err());
    assert!(HeadRecord::from_json(b"{").is_err());
    assert!(HeadRecord::from_json(b"null").is_err());
    assert!(HeadRecord::from_json(b"[]").is_err());
}

#[test]
fn wrong_types_and_negative_numbers_are_refused() {
    let json = sample_json();
    let cases = [
        mutated(&json, "\"generation\":3", "\"generation\":\"3\""),
        mutated(&json, "\"generation\":3", "\"generation\":-1"),
        mutated(&json, "\"size\":4195538", "\"size\":-1"),
        mutated(&json, "\"deleted\":false", "\"deleted\":1"),
        mutated(&json, "\"format\":1", "\"format\":\"1\""),
    ];
    for case in cases {
        assert!(HeadRecord::from_json(case.as_bytes()).is_err(), "{case}");
    }
}

#[test]
fn off_shape_ids_and_fields_are_refused() {
    let json = sample_json();
    let file_ref = FileRef::of_key("s3drive/data/hello.bin");
    let cases = [
        mutated(&json, &"a".repeat(64), &"A".repeat(64)),
        mutated(&json, &"a".repeat(64), &"a".repeat(63)),
        mutated(&json, "\"manifest_sha256\":\"", "\"manifest_sha256\":\"zz"),
        mutated(
            &json,
            "\".s3drive/chunks/manifests/abcdef/00000000000000000003.cbor\"",
            "\"\"",
        ),
        mutated(
            &json,
            "0194f1c2-3d4e-7f60-8a9b-0c1d2e3f4a5b",
            "0194f1c2\n3d4e",
        ),
        mutated(&json, "\"generation\":3", "\"generation\":0"),
        mutated(&json, "\"chunk_size\":4194304", "\"chunk_size\":3145728"),
        mutated(&json, file_ref.as_str(), &"0".repeat(63)),
        mutated(&json, file_ref.as_str(), &"g".repeat(64)),
    ];
    for case in cases {
        let error = HeadRecord::from_json(case.as_bytes()).unwrap_err();
        assert!(
            matches!(
                error,
                ManifestError::InvalidId { .. } | ManifestError::Malformed(_)
            ),
            "{error:?} for {case}"
        );
    }
}

#[test]
fn non_deleted_head_requires_manifest_fields() {
    let mut record = sample_head();
    record.manifest_key.clear();
    assert!(record.to_json().is_err());
    record.manifest_key = "k".to_owned();
    record.manifest_sha256.clear();
    assert!(record.to_json().is_err());
}

#[test]
fn oversized_head_json_is_refused_before_parse() {
    let mut bytes = sample_json().into_bytes();
    bytes.resize(64 * 1024 + 1, b' ');
    let error = HeadRecord::from_json(&bytes).unwrap_err();
    assert!(matches!(error, ManifestError::TooLarge { .. }), "{error:?}");
}
