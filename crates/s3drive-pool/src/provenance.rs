//! Provenance derivations for one stored piece: the key digest and the member
//! endpoint fingerprint a `chunk_pieces` row carries.
//!
//! Both values are derived, never taken from a row: a catalog row that names a
//! different member prefix, pool, endpoint, bucket or shard no longer matches
//! the derivation and is refused before its key is used (design §4.1, security
//! C3/C12). Neither value is a secret: they name *where* and *under which
//! identity* a piece lives, never the bytes or a credential.
//!
//! ## The formulas (frozen)
//!
//! Every field is length-prefixed with a big-endian `u64` byte count, so no two
//! different tuples can produce the same input (a prefixing field cannot be
//! confused with the next one).
//!
//! ```text
//! key_digest               = "blake3:" + hex(blake3(
//!     field("s3drive piece key v1")
//!  || field(member prefix)          -- MemberSpec.prefix, "" for the bucket root
//!  || field(pool id)                -- Pool.id.as_str() / pool_state.name
//!  || field(chunk id)               -- 64 lowercase hex
//!  || shard_tag                     -- 0x00 for a raw piece, 0x01 || shard (0..=5) for EC
//! ))
//!
//! endpoint_fingerprint     = "sha256:" + hex(sha256(
//!     field("s3drive piece endpoint v1")
//!  || field(member id)
//!  || field(endpoint)               -- the spec's normalized endpoint string
//!  || field(bucket)
//!  || field(prefix)
//! ))
//! ```
//!
//! The endpoint fingerprint intentionally differs from the credential blob's
//! `endpoint_sha256` (which is only the normalized endpoint): a piece row has
//! to notice a member that moved bucket or key prefix as well as one that moved
//! host.
//!
//! The formulas live here so the catalog can verify a row without depending on
//! `s3drive-chunk` (which depends on the catalog). `s3drive-chunk::piece_write`
//! carries the same frozen formula; the golden vector in this module's tests is
//! the contract between the two copies.

use std::fmt::Write as _;

use sha2::{Digest, Sha256};

/// Domain separator of [`piece_key_digest`]; bump it if the formula changes.
pub const PIECE_KEY_DIGEST_DOMAIN: &[u8] = b"s3drive piece key v1";

/// Domain separator of [`member_endpoint_fingerprint`].
pub const PIECE_ENDPOINT_DOMAIN: &[u8] = b"s3drive piece endpoint v1";

/// The digest of the key derivation for one piece: member prefix, pool, chunk
/// id and shard, folded with BLAKE3.
///
/// `prefix` is the member's normalized key prefix (`""` for the bucket root),
/// `pool_id` the pool name (`Pool.id` / `pool_state.name`), `chunk_id_hex` the
/// 64 lowercase hex chunk id and `shard` `None` for a raw piece or
/// `Some(0..=5)` for an EC shard. The result is `"blake3:"` followed by 64
/// lowercase hex characters, ready for the `chunk_pieces.key_digest` column.
#[must_use]
pub fn piece_key_digest(
    prefix: &str,
    pool_id: &str,
    chunk_id_hex: &str,
    shard: Option<u8>,
) -> String {
    let mut input = Vec::with_capacity(160);
    field(&mut input, PIECE_KEY_DIGEST_DOMAIN);
    field(&mut input, prefix.as_bytes());
    field(&mut input, pool_id.as_bytes());
    field(&mut input, chunk_id_hex.as_bytes());
    match shard {
        None => input.push(0),
        Some(index) => {
            input.push(1);
            input.push(index);
        }
    }
    let digest = blake3::hash(&input);
    format!("blake3:{}", hex(digest.as_bytes()))
}

/// The fingerprint of the member identity a piece was written for: member id,
/// normalized endpoint, bucket and key prefix, folded with SHA-256.
///
/// The result is `"sha256:"` followed by 64 lowercase hex characters, ready for
/// the `chunk_pieces.endpoint_fingerprint` column.
#[must_use]
pub fn member_endpoint_fingerprint(
    member_id: &str,
    endpoint: &str,
    bucket: &str,
    prefix: &str,
) -> String {
    let mut input = Vec::with_capacity(192);
    field(&mut input, PIECE_ENDPOINT_DOMAIN);
    field(&mut input, member_id.as_bytes());
    field(&mut input, endpoint.as_bytes());
    field(&mut input, bucket.as_bytes());
    field(&mut input, prefix.as_bytes());
    let digest = Sha256::digest(&input);
    format!("sha256:{}", hex(&digest))
}

/// Append one length-prefixed field: big-endian `u64` byte count, then bytes.
fn field(out: &mut Vec<u8>, bytes: &[u8]) {
    let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        // writing into a String cannot fail
        let _ = write!(out, "{byte:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn chunk(tag: u8) -> String {
        format!("{tag:02x}{}", "ab".repeat(31))
    }

    #[test]
    fn the_key_digest_matches_the_frozen_golden_vector() {
        let digest = piece_key_digest("data/", "production", &chunk(0x11), None);
        assert_eq!(
            digest,
            "blake3:18a33a07ea8e93bb8745408ed1492a4b7772fff6dd825c1a83bbca288c31fa0d"
        );
        assert_eq!(digest.len(), "blake3:".len() + 64);
        assert!(
            digest["blake3:".len()..]
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        );
    }

    #[test]
    fn the_key_digest_separates_every_field() {
        let id = chunk(0x11);
        let base = piece_key_digest("data/", "production", &id, None);
        assert_ne!(base, piece_key_digest("other/", "production", &id, None));
        assert_ne!(base, piece_key_digest("data/", "staging", &id, None));
        assert_ne!(
            base,
            piece_key_digest("data/", "production", &chunk(0x12), None)
        );
        assert_ne!(base, piece_key_digest("data/", "production", &id, Some(0)));
        assert_ne!(
            piece_key_digest("data/", "production", &id, Some(0)),
            piece_key_digest("data/", "production", &id, Some(5))
        );
        // length prefixes keep a split from colliding with the next field
        assert_ne!(
            piece_key_digest("ab", "c", &id, None),
            piece_key_digest("a", "bc", &id, None)
        );
    }

    #[test]
    fn the_endpoint_fingerprint_has_the_documented_shape() {
        let fingerprint =
            member_endpoint_fingerprint("aws", "https://aws.example", "pool", "data/");
        assert!(fingerprint.starts_with("sha256:"));
        assert_eq!(fingerprint.len(), "sha256:".len() + 64);
        assert!(
            fingerprint["sha256:".len()..]
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        );
        let base = member_endpoint_fingerprint("aws", "https://aws.example", "pool", "data/");
        assert_eq!(fingerprint, base);
        assert_ne!(
            fingerprint,
            member_endpoint_fingerprint("r2", "https://aws.example", "pool", "data/")
        );
        assert_ne!(
            fingerprint,
            member_endpoint_fingerprint("aws", "https://aws2.example", "pool", "data/")
        );
        assert_ne!(
            fingerprint,
            member_endpoint_fingerprint("aws", "https://aws.example", "other", "data/")
        );
        assert_ne!(
            fingerprint,
            member_endpoint_fingerprint("aws", "https://aws.example", "pool", "other/")
        );
    }
}
