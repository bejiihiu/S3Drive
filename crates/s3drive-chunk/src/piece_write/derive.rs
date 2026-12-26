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
//!  || field(pool id)                -- Pool.id.as_str()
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
//! host. T30 copies these two strings on a piece move only where the target
//! member's own derivation is unavailable; T26/T32/T43 recompute them with the
//! functions here.

use std::fmt::Write as _;

use s3drive_manifest::ChunkId;
use s3drive_pool::MemberSpec;
use sha2::{Digest, Sha256};

/// Domain separator of [`piece_key_digest`]; bump it if the formula changes.
pub const PIECE_KEY_DIGEST_DOMAIN: &[u8] = b"s3drive piece key v1";

/// Domain separator of [`member_endpoint_fingerprint`].
pub const PIECE_ENDPOINT_DOMAIN: &[u8] = b"s3drive piece endpoint v1";

/// The digest of the key derivation for one piece: member prefix, pool, chunk
/// id and shard, folded with BLAKE3.
///
/// `shard` is `None` for a raw piece (single or mirror) and `Some(0..=5)` for an
/// EC shard. The result is `"blake3:"` followed by 64 lowercase hex characters,
/// ready for the `chunk_pieces.key_digest` column.
#[must_use]
pub fn piece_key_digest(
    spec: &MemberSpec,
    pool_id: &str,
    chunk_id: &ChunkId,
    shard: Option<u8>,
) -> String {
    let mut input = Vec::with_capacity(160);
    field(&mut input, PIECE_KEY_DIGEST_DOMAIN);
    field(&mut input, spec.prefix.as_bytes());
    field(&mut input, pool_id.as_bytes());
    let hex_id = chunk_id.to_hex();
    field(&mut input, hex_id.as_bytes());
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
pub fn member_endpoint_fingerprint(spec: &MemberSpec) -> String {
    let mut input = Vec::with_capacity(192);
    field(&mut input, PIECE_ENDPOINT_DOMAIN);
    field(&mut input, spec.id.as_str().as_bytes());
    field(&mut input, spec.endpoint.as_str().as_bytes());
    field(&mut input, spec.bucket.as_bytes());
    field(&mut input, spec.prefix.as_bytes());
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

    use s3drive_pool::{Endpoint, HostPolicy, MemberId, ProviderKind};

    use super::*;

    fn spec(name: &str, bucket: &str, prefix: &str) -> MemberSpec {
        let endpoint = Endpoint::parse(
            &format!("https://{name}.example.com"),
            &HostPolicy::strict(),
        )
        .unwrap();
        let mut spec = MemberSpec::new(
            MemberId::new(name).unwrap(),
            ProviderKind::S3,
            endpoint,
            "auto",
            bucket,
        )
        .unwrap();
        spec.prefix = prefix.to_owned();
        spec
    }

    fn chunk(tag: u8) -> ChunkId {
        ChunkId::parse(&format!("{tag:02x}{}", "ab".repeat(31))).unwrap()
    }

    #[test]
    fn the_key_digest_has_the_documented_shape_and_is_stable() {
        let member = spec("aws", "pool", "data/");
        let digest = piece_key_digest(&member, "production", &chunk(0x11), None);
        assert!(digest.starts_with("blake3:"), "{digest}");
        assert_eq!(digest.len(), "blake3:".len() + 64);
        assert!(
            digest["blake3:".len()..]
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        );
        // pinned golden value: changing the encoding must be a deliberate bump
        assert_eq!(
            digest,
            "blake3:18a33a07ea8e93bb8745408ed1492a4b7772fff6dd825c1a83bbca288c31fa0d"
        );
    }

    #[test]
    fn every_field_changes_the_key_digest() {
        let a = spec("aws", "pool", "data/");
        let b = spec("aws", "pool", "other/");
        let c = spec("r2", "pool", "elsewhere/");
        let same_place = spec("r2", "pool", "data/");
        let id = chunk(0x11);
        let base = piece_key_digest(&a, "production", &id, None);
        assert_ne!(base, piece_key_digest(&b, "production", &id, None));
        assert_ne!(base, piece_key_digest(&a, "staging", &id, None));
        assert_ne!(base, piece_key_digest(&a, "production", &chunk(0x12), None));
        assert_ne!(base, piece_key_digest(&a, "production", &id, Some(0)));
        assert_ne!(
            piece_key_digest(&a, "production", &id, Some(5)),
            piece_key_digest(&c, "production", &id, Some(5))
        );
        // the formula names the member prefix, not the member identity: two
        // members sharing a prefix and pool derive the same key digest, and
        // the row's member id + endpoint fingerprint are what tell them apart.
        assert_eq!(base, piece_key_digest(&same_place, "production", &id, None));
        for shard in 0..6 {
            for other in 0..6 {
                if shard != other {
                    assert_ne!(
                        piece_key_digest(&a, "production", &id, Some(shard)),
                        piece_key_digest(&a, "production", &id, Some(other))
                    );
                }
            }
        }
    }

    #[test]
    fn a_prefix_split_cannot_collide_with_the_next_field() {
        // ("ab", "c") and ("a", "bc") must differ: the length prefix makes the
        // concatenation injective.
        let mut one = spec("aws", "pool", "ab");
        let mut two = spec("aws", "pool", "a");
        one.prefix = "ab".to_owned();
        two.prefix = "a".to_owned();
        let id = chunk(0x21);
        // feed the same pool id "c..." vs "bc" through the pool field
        assert_ne!(
            piece_key_digest(&one, "c", &id, None),
            piece_key_digest(&two, "bc", &id, None)
        );
    }

    #[test]
    fn the_endpoint_fingerprint_folds_member_endpoint_bucket_and_prefix() {
        let base = spec("aws", "pool", "data/");
        let fingerprint = member_endpoint_fingerprint(&base);
        assert!(fingerprint.starts_with("sha256:"));
        assert_eq!(fingerprint.len(), "sha256:".len() + 64);
        let mut bucket = base.clone();
        bucket.bucket = "elsewhere".to_owned();
        let mut prefix = base.clone();
        prefix.prefix = "other/".to_owned();
        let mut host = spec("aws", "pool", "data/");
        host.endpoint = Endpoint::parse("https://aws2.example.com", &HostPolicy::strict()).unwrap();
        let other_member = spec("r2", "pool", "data/");
        assert_ne!(fingerprint, member_endpoint_fingerprint(&bucket));
        assert_ne!(fingerprint, member_endpoint_fingerprint(&prefix));
        assert_ne!(fingerprint, member_endpoint_fingerprint(&host));
        assert_ne!(fingerprint, member_endpoint_fingerprint(&other_member));
        assert_eq!(fingerprint, member_endpoint_fingerprint(&base));
    }
}
