//! Decoding side: canonical CBOR enforcement, the format version gate, unknown
//! fields, and hostile inputs that must fail typed and without big allocations.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use ciborium::Value;
use common::{
    chunks_mut, decode_change, decode_spliced, empty_manifest, encode_value, field, field_mut,
    first_chunk_mut, manifest_value, sample_manifest, single_short_manifest,
};
use s3drive_manifest::{EncFields, Manifest, ManifestError};

// --- typed refusals that only exist on the decode path ----------------------

#[test]
fn decode_reports_digest_shape_errors_typed() {
    let error = decode_change(&sample_manifest(), |value| {
        let chunk = first_chunk_mut(value);
        let Value::Array(digest) = field_mut(chunk, "checksum") else {
            panic!("digest array");
        };
        let Value::Bytes(bytes) = &mut digest[1] else {
            panic!("digest bytes");
        };
        bytes.pop();
    })
    .unwrap_err();
    assert!(
        matches!(
            error,
            ManifestError::BadChecksumShape { chunk_index: 0, .. }
        ),
        "{error:?}"
    );

    let error = decode_change(&sample_manifest(), |value| {
        let chunk = first_chunk_mut(value);
        let Value::Array(digest) = field_mut(chunk, "blocks_digest") else {
            panic!("digest array");
        };
        let Value::Bytes(bytes) = &mut digest[1] else {
            panic!("digest bytes");
        };
        bytes.push(0);
    })
    .unwrap_err();
    assert!(
        matches!(error, ManifestError::BadBlockDigest { chunk_index: 0, .. }),
        "{error:?}"
    );
}

#[test]
fn decode_reports_chunk_id_length_as_invalid_id() {
    let error = decode_change(&sample_manifest(), |value| {
        let chunk = first_chunk_mut(value);
        let Value::Bytes(id) = field_mut(chunk, "id") else {
            panic!("id bytes");
        };
        id.pop();
    })
    .unwrap_err();
    assert!(
        matches!(
            error,
            ManifestError::InvalidId {
                what: "chunk id",
                ..
            }
        ),
        "{error:?}"
    );
}

#[test]
fn decode_reports_bad_checksum_algorithm_typed() {
    let error = decode_change(&sample_manifest(), |value| {
        let chunk = first_chunk_mut(value);
        let Value::Array(digest) = field_mut(chunk, "checksum") else {
            panic!("digest array");
        };
        digest[0] = Value::Integer(9.into());
    })
    .unwrap_err();
    assert!(
        matches!(
            error,
            ManifestError::BadChecksumShape { chunk_index: 0, .. }
        ),
        "{error:?}"
    );
}

#[test]
fn decode_reports_duplicate_ids_typed() {
    let manifest = sample_manifest();
    let duplicate = manifest.chunks[0].id.clone();
    let source = manifest_value(&manifest);
    let Value::Array(items) = field(&source, "chunks") else {
        panic!("chunks array");
    };
    let id_value = field(&items[0], "id").clone();
    let error = decode_change(&manifest, |value| {
        let second = &mut chunks_mut(value)[1];
        *field_mut(second, "id") = id_value;
    })
    .unwrap_err();
    assert!(
        matches!(&error, ManifestError::DuplicateChunk(found) if found == &duplicate),
        "{error:?}"
    );
}

// --- version gate, encryption, unknown fields ------------------------------

#[test]
fn format_version_gate() {
    let mut manifest = sample_manifest();
    manifest.format = 2;
    let error = manifest.validate().unwrap_err();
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
    assert!(matches!(
        manifest.encode(1 << 20).unwrap_err(),
        ManifestError::FormatTooNew { .. }
    ));

    manifest.format = 0;
    assert!(matches!(
        manifest.encode(1 << 20).unwrap_err(),
        ManifestError::Malformed(_)
    ));
}

#[test]
fn decode_peeks_format_and_refuses_future_version_by_number() {
    let error = decode_change(&sample_manifest(), |value| {
        *field_mut(value, "format") = Value::Integer(2.into());
    })
    .unwrap_err();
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

    // A future manifest may add fields and reorder keys; the version check
    // comes before unknown-field and canonicality checks.
    let mut value = manifest_value(&sample_manifest());
    *field_mut(&mut value, "format") = Value::Integer(2.into());
    if let Value::Map(entries) = &mut value {
        entries.reverse();
        entries.push((Value::Text("future_field".to_owned()), Value::Array(vec![])));
    }
    let error = Manifest::decode(&encode_value(&value), 1 << 20).unwrap_err();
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

    // An old/zero format is malformed rather than "too new".
    let error = decode_change(&sample_manifest(), |value| {
        *field_mut(value, "format") = Value::Integer(0.into());
    })
    .unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");
}

#[test]
fn encryption_fields_are_refused_in_format_1() {
    let mut manifest = sample_manifest();
    manifest.enc = Some(EncFields {
        alg: 1,
        nonce: vec![1, 2, 3],
        key_id: vec![4, 5],
    });
    let error = manifest.validate().unwrap_err();
    assert!(
        matches!(error, ManifestError::UnsupportedEncryption),
        "{error:?}"
    );
    assert!(matches!(
        manifest.encode(1 << 20).unwrap_err(),
        ManifestError::UnsupportedEncryption
    ));

    // On the wire a non-null `enc` reaches the same typed refusal while staying canonical.
    let error = decode_change(&sample_manifest(), |value| {
        *field_mut(value, "enc") = Value::Integer(1.into());
    })
    .unwrap_err();
    assert!(
        matches!(error, ManifestError::UnsupportedEncryption),
        "{error:?}"
    );
}

#[test]
fn unknown_field_in_format_1_is_malformed() {
    let mut bytes = sample_manifest().encode(1 << 20).unwrap();
    bytes[0] = 0xab; // map of 11 pairs instead of 10
    bytes.extend_from_slice(&[0x61, b'z', 0x00]);
    let error = Manifest::decode(&bytes, 1 << 20).unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");

    let error = decode_change(&sample_manifest(), |value| {
        if let Value::Map(entries) = value {
            entries.push((Value::Text("extra".to_owned()), Value::Null));
        }
    })
    .unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");
}

#[test]
fn missing_field_is_malformed() {
    let error = decode_change(&sample_manifest(), |value| {
        if let Value::Map(entries) = value {
            entries.retain(|(key, _)| key.as_text() != Some("generation"));
        }
    })
    .unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");
}

#[test]
fn wrong_field_type_is_malformed() {
    let error = decode_change(&sample_manifest(), |value| {
        *field_mut(value, "size") = Value::Float(1.0);
    })
    .unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");

    let error = decode_change(&sample_manifest(), |value| {
        *field_mut(value, "parent_generation") = Value::Text("2".to_owned());
    })
    .unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");
}

#[test]
fn encoding_must_be_a_known_tag() {
    let error = decode_change(&sample_manifest(), |value| {
        let chunk = first_chunk_mut(value);
        *field_mut(chunk, "encoding") = Value::Tag(2, Box::new(Value::Null));
    })
    .unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");

    let error = decode_change(&sample_manifest(), |value| {
        let chunk = first_chunk_mut(value);
        *field_mut(chunk, "encoding") = Value::Integer(0.into());
    })
    .unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");

    let error = decode_change(&sample_manifest(), |value| {
        let chunk = first_chunk_mut(value);
        *field_mut(chunk, "encoding") = Value::Text("raw".to_owned());
    })
    .unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");
}

#[test]
fn digest_bytes_must_be_a_byte_string() {
    let error = decode_change(&sample_manifest(), |value| {
        let chunk = first_chunk_mut(value);
        let Value::Array(digest) = field_mut(chunk, "checksum") else {
            panic!("digest array");
        };
        digest[1] = Value::Array(vec![Value::Integer(1.into()); 32]);
    })
    .unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");
}

// --- canonical CBOR ---------------------------------------------------------

#[test]
fn trailing_bytes_are_non_canonical() {
    let mut bytes = empty_manifest().encode(1 << 20).unwrap();
    bytes.push(0x00);
    let error = Manifest::decode(&bytes, 1 << 20).unwrap_err();
    assert!(matches!(error, ManifestError::NonCanonical), "{error:?}");
}

#[test]
fn reordered_map_keys_are_non_canonical() {
    let error = decode_change(&empty_manifest(), |value| {
        if let Value::Map(entries) = value {
            entries.swap(0, 1);
        }
    })
    .unwrap_err();
    assert!(matches!(error, ManifestError::NonCanonical), "{error:?}");
}

#[test]
fn non_shortest_integers_are_non_canonical() {
    let bytes = sample_manifest().encode(1 << 20).unwrap();
    let needle = [0x65, b'i', b'n', b'd', b'e', b'x', 0x00];
    let replacement = [0x65, b'i', b'n', b'd', b'e', b'x', 0x18, 0x00];
    let spliced = decode_spliced(&bytes, &needle, &replacement);
    let error = Manifest::decode(&spliced, 1 << 20).unwrap_err();
    assert!(matches!(error, ManifestError::NonCanonical), "{error:?}");
}

#[test]
fn indefinite_length_items_are_non_canonical() {
    let empty = empty_manifest().encode(1 << 20).unwrap();

    let indefinite_array = decode_spliced(
        &empty,
        &[0x66, b'c', b'h', b'u', b'n', b'k', b's', 0x80],
        &[0x66, b'c', b'h', b'u', b'n', b'k', b's', 0x9f, 0xff],
    );
    let error = Manifest::decode(&indefinite_array, 1 << 20).unwrap_err();
    assert!(matches!(error, ManifestError::NonCanonical), "{error:?}");

    let mut indefinite_map = empty;
    assert_eq!(indefinite_map[0] & 0xf0, 0xa0);
    indefinite_map[0] = 0xbf;
    indefinite_map.push(0xff);
    let error = Manifest::decode(&indefinite_map, 1 << 20).unwrap_err();
    assert!(matches!(error, ManifestError::NonCanonical), "{error:?}");
}

#[test]
fn undefined_in_place_of_null_is_non_canonical() {
    let mut bytes = empty_manifest().encode(1 << 20).unwrap();
    let position = bytes
        .windows(5)
        .position(|window| window == [0x63, b'e', b'n', b'c', 0xf6])
        .unwrap();
    bytes[position + 4] = 0xf7;
    let error = Manifest::decode(&bytes, 1 << 20).unwrap_err();
    assert!(matches!(error, ManifestError::NonCanonical), "{error:?}");
}

// --- limits and hostile input ----------------------------------------------

#[test]
fn byte_caps_are_checked_before_parsing() {
    let bytes = sample_manifest().encode(1 << 20).unwrap();
    let error = Manifest::decode(&bytes, bytes.len() - 1).unwrap_err();
    assert!(
        matches!(
            error,
            ManifestError::TooLarge { bytes: actual, limit }
                if actual == bytes.len() && limit == bytes.len() - 1
        ),
        "{error:?}"
    );

    // Garbage over the cap is TooLarge, not Malformed: the cap wins before a parser runs.
    let error = Manifest::decode(b"this is not cbor at all", 4).unwrap_err();
    assert!(matches!(error, ManifestError::TooLarge { .. }), "{error:?}");

    let error = sample_manifest().encode(bytes.len() - 1).unwrap_err();
    assert!(matches!(error, ManifestError::TooLarge { .. }), "{error:?}");
    // Exact fit is fine.
    assert!(sample_manifest().encode(bytes.len()).is_ok());
}

#[test]
fn empty_and_garbage_input_is_malformed_not_a_panic() {
    let cases: &[&[u8]] = &[
        b"",
        b"\x00",
        b"\xff",
        b"\x18",
        b"\xa1",
        b"\xaa\x63enc\xf6",
        b"not cbor",
        &[0x82, 0x01],
    ];
    for bytes in cases {
        let error = Manifest::decode(bytes, 1 << 20).unwrap_err();
        assert!(
            matches!(error, ManifestError::Malformed(_)),
            "{bytes:?} gave {error:?}"
        );
    }
}

#[test]
fn deeply_nested_cbor_is_refused_without_stack_overflow() {
    let mut bytes = vec![0x81_u8; 1000];
    bytes.push(0x00);
    let error = Manifest::decode(&bytes, 1 << 20).unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");
}

#[test]
fn huge_claimed_array_or_bytes_lengths_do_not_allocate_that_much() {
    // A CBOR array of 2^32-2 items with nothing in it must fail quickly and
    // without reserving 4 billion elements.
    let empty = empty_manifest().encode(1 << 20).unwrap();
    let chunks_header = [0x66, b'c', b'h', b'u', b'n', b'k', b's', 0x80];
    let huge_array = [
        0x66, b'c', b'h', b'u', b'n', b'k', b's', 0x9a, 0xff, 0xff, 0xff, 0xfe,
    ];
    let hostile = decode_spliced(&empty, &chunks_header, &huge_array);
    let error = Manifest::decode(&hostile, 1 << 20).unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");

    // A byte string claiming 2^32-1 bytes with no payload must not reserve that.
    let single = single_short_manifest().encode(1 << 20).unwrap();
    let id_field = [0x62, b'i', b'd', 0x58, 0x20];
    let huge_bytes = [0x62, b'i', b'd', 0x5a, 0xff, 0xff, 0xff, 0xff];
    let hostile = decode_spliced(&single, &id_field, &huge_bytes);
    let error = Manifest::decode(&hostile, 1 << 20).unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");
}

#[test]
fn digest_algorithm_limits_are_enforced_on_decode() {
    let error = decode_change(&sample_manifest(), |value| {
        let chunk = first_chunk_mut(value);
        let Value::Array(digest) = field_mut(chunk, "blocks_digest") else {
            panic!("digest array");
        };
        digest[0] = Value::Integer(3.into());
    })
    .unwrap_err();
    assert!(
        matches!(error, ManifestError::BadBlockDigest { chunk_index: 0, .. }),
        "{error:?}"
    );
}

#[test]
fn chunk_index_field_is_checked_by_decoder() {
    // Two chunks with the same index: parse succeeds, validation names the gap.
    let error = decode_change(&sample_manifest(), |value| {
        let second = &mut chunks_mut(value)[1];
        *field_mut(second, "index") = Value::Integer(0.into());
    })
    .unwrap_err();
    assert!(
        matches!(
            error,
            ManifestError::ChunksNotContiguous {
                expected: 1,
                found: 0
            }
        ),
        "{error:?}"
    );
}
