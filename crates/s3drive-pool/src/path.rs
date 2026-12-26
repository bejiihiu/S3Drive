//! Pool-relative paths and prefixes.
//!
//! One normalizer for member prefixes, placement rule paths and replication
//! rule paths, so "does this rule apply" and "what does this member prefix"
//! look like cannot disagree between the CLI, the rebalancer and the store.
//!
//! A prefix is relative to the pool root, has no leading slash, no `.`/`..`
//! segments, no backslash and no control characters, and always ends with `/`
//! once normalized. The empty prefix means the pool root.

use std::fmt;
use std::str::FromStr;

use s3drive_core::ObjectKey;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::error::PoolError;

/// The prefix the pool owns. Keys under it are control objects — the exclusive
/// lock, catalog records, the journal — and never follow placement policy.
pub const DEFAULT_RESERVED_PREFIX: &str = ".s3drive/";

/// Longest accepted path or prefix, in bytes.
pub const MAX_PATH_LEN: usize = 1024;

/// Why a path or prefix was refused.
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error, PartialEq, Eq)]
pub enum PathError {
    #[error("path is {len} bytes, the limit is {max}")]
    TooLong { len: usize, max: usize },
    #[error("path contains a control character: {path:?}")]
    ControlChar { path: String },
    #[error("path contains a backslash, which is a Windows separator, not a key: {path:?}")]
    Backslash { path: String },
    #[error("path must be pool-relative, so it cannot start with '/': {path:?}")]
    LeadingSlash { path: String },
    #[error("path has a '..' segment: {path:?}")]
    DotDot { path: String },
    #[error("path has an empty or '.' segment: {path:?}")]
    EmptySegment { path: String },
    #[error("path is not normalized, write {normalized:?} instead of {path:?}")]
    NotNormalized { path: String, normalized: String },
}

/// Put a prefix into the one accepted shape: no leading slash, no dot
/// segments, exactly one trailing slash.
///
/// This does not trim whitespace. A prefix that ends in a space is a different
/// key from one that does not, and silently "fixing" it would rename a path.
pub fn normalize_prefix(raw: &str) -> Result<String, PathError> {
    if raw.len() > MAX_PATH_LEN {
        return Err(PathError::TooLong {
            len: raw.len(),
            max: MAX_PATH_LEN,
        });
    }
    if raw.is_empty() {
        return Ok(String::new());
    }
    if raw.chars().any(char::is_control) {
        return Err(PathError::ControlChar {
            path: raw.to_owned(),
        });
    }
    if raw.contains('\\') {
        return Err(PathError::Backslash {
            path: raw.to_owned(),
        });
    }
    if raw.starts_with('/') {
        return Err(PathError::LeadingSlash {
            path: raw.to_owned(),
        });
    }
    let body = raw.trim_end_matches('/');
    if body.is_empty() {
        // only reachable for "/", which the leading-slash check already caught.
        return Err(PathError::LeadingSlash {
            path: raw.to_owned(),
        });
    }
    for segment in body.split('/') {
        if segment.is_empty() || segment == "." {
            return Err(PathError::EmptySegment {
                path: raw.to_owned(),
            });
        }
        if segment == ".." {
            return Err(PathError::DotDot {
                path: raw.to_owned(),
            });
        }
    }
    let mut normalized = String::with_capacity(body.len() + 1);
    normalized.push_str(body);
    normalized.push('/');
    Ok(normalized)
}

/// Whether `path` is already in the shape [`normalize_prefix`] produces.
pub fn is_normalized(path: &str) -> bool {
    path.is_empty() || normalize_prefix(path).is_ok_and(|normalized| normalized == path)
}

/// Whether `path` sits under `prefix`. The empty prefix is the whole pool.
///
/// Both sides are expected to be normalized, so a segment boundary is implied
/// by the trailing slash: `projects/` does not match `projectsx/file`.
pub fn path_is_under(path: &str, prefix: &str) -> bool {
    prefix.is_empty() || path.starts_with(prefix)
}

/// Prefix the pool owns for chunk data pieces.
///
/// Deliberately not under the reserved control prefix: control objects live
/// under `<reserved_prefix>/chunks/…`, chunk bytes live here, and import /
/// namespace adoption skips this prefix.
pub const CHUNK_KEY_PREFIX: &str = "s3drive/chunks/";

/// A chunk id is 32 bytes written as 64 lowercase hex characters.
pub const CHUNK_ID_HEX_LEN: usize = 64;

/// Highest EC shard index: 4+2 systematic Reed-Solomon has six shards 0..=5.
pub const MAX_EC_SHARD: u8 = 5;

const RAW_KIND: &str = "r";
const EC_KIND: &str = "e";

/// Why a chunk id or a derived chunk key was refused.
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ChunkKeyError {
    #[error("chunk id must be {expected} lowercase hex characters, got {len}")]
    IdLength { len: usize, expected: usize },
    #[error("chunk id contains {ch:?}; only lowercase hex (0-9, a-f) is allowed")]
    IdChar { ch: char },
    #[error("an EC shard index must be 0..={max}, got {shard}")]
    ShardOutOfRange { shard: u8, max: u8 },
    #[error("a raw piece is stored whole, so its piece index must be 0, got {index}")]
    RawPieceIndex { index: u8 },
    #[error("derived chunk key is not a valid object key: {reason}")]
    InvalidKey { reason: String },
}

/// A chunk id: 32 bytes, written as 64 lowercase hex characters.
///
/// A closed type on purpose: ids arrive from manifests, listings and catalog
/// rows, and none of those is trusted to pick a physical key. Parsing is the
/// only door, `chunk_object_key` builds the key from the bytes, and the caller
/// re-derives and compares it instead of trusting a stored string.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ChunkId([u8; 32]);

impl ChunkId {
    /// Wrap 32 raw bytes.
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// The raw 32 bytes.
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Parse 64 lowercase hex characters. Uppercase is refused: the wire form
    /// has one spelling, so two strings can never name the same chunk key.
    pub fn parse(raw: &str) -> Result<Self, ChunkKeyError> {
        if raw.len() != CHUNK_ID_HEX_LEN {
            return Err(ChunkKeyError::IdLength {
                len: raw.len(),
                expected: CHUNK_ID_HEX_LEN,
            });
        }
        if let Some(ch) = raw
            .chars()
            .find(|ch| !ch.is_ascii_digit() && !matches!(ch, 'a'..='f'))
        {
            return Err(ChunkKeyError::IdChar { ch });
        }
        let bytes = raw.as_bytes();
        let mut id = [0u8; 32];
        for (index, slot) in id.iter_mut().enumerate() {
            let high = nibble(bytes[index * 2]);
            let low = nibble(bytes[index * 2 + 1]);
            *slot = (high << 4) | low;
        }
        Ok(Self(id))
    }

    /// Lowercase hex, 64 characters.
    pub fn to_hex(&self) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut out = String::with_capacity(CHUNK_ID_HEX_LEN);
        for byte in self.0 {
            out.push(HEX[usize::from(byte >> 4)] as char);
            out.push(HEX[usize::from(byte & 0x0f)] as char);
        }
        out
    }
}

/// A hex digit that already passed the lowercase check.
fn nibble(byte: u8) -> u8 {
    match byte {
        b'0'..=b'9' => byte - b'0',
        // the character check ran before this, so only a-f remain
        _ => byte - b'a' + 10,
    }
}

impl fmt::Display for ChunkId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

impl FromStr for ChunkId {
    type Err = ChunkKeyError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        Self::parse(raw)
    }
}

impl Serialize for ChunkId {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_hex())
    }
}

impl<'de> Deserialize<'de> for ChunkId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).map_err(serde::de::Error::custom)
    }
}

/// What a physical chunk key says it holds.
///
/// `shard` is `None` for a whole raw chunk and `Some(0..=5)` for one EC shard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedChunkKey {
    /// the chunk the piece belongs to.
    pub id: ChunkId,
    /// the EC shard index; `None` means a raw chunk piece.
    pub shard: Option<u8>,
}

/// The physical key for a chunk piece.
///
/// Raw chunk: `s3drive/chunks/r/<id[0..2]>/<id>`. EC shard `s`:
/// `s3drive/chunks/e/<id[0..2]>/<id>/<s>`. The key is derived from the id and
/// shard only — no path, no member, no user input ever reaches it.
pub fn chunk_object_key(id: &ChunkId, shard: Option<u8>) -> Result<ObjectKey, PoolError> {
    derive_chunk_key(id, shard).map_err(PoolError::ChunkKey)
}

/// The same derivation as [`chunk_object_key`], without wrapping the error in
/// `PoolError` so the piece vocabulary can report the key error directly.
pub(crate) fn derive_chunk_key(
    id: &ChunkId,
    shard: Option<u8>,
) -> Result<ObjectKey, ChunkKeyError> {
    let hex = id.to_hex();
    let prefix = &hex[..2];
    let raw = match shard {
        None => format!("{CHUNK_KEY_PREFIX}{RAW_KIND}/{prefix}/{hex}"),
        Some(shard) => {
            if shard > MAX_EC_SHARD {
                return Err(ChunkKeyError::ShardOutOfRange {
                    shard,
                    max: MAX_EC_SHARD,
                });
            }
            format!("{CHUNK_KEY_PREFIX}{EC_KIND}/{prefix}/{hex}/{shard}")
        }
    };
    ObjectKey::new(raw).map_err(|error| ChunkKeyError::InvalidKey {
        reason: error.to_string(),
    })
}

/// Parse a physical chunk key back into `(id, shard)`.
///
/// Strict on purpose: only the canonical shape `chunk_object_key` produces is
/// accepted. The `<id[0..2]>` directory has to match the id, hex must be
/// lowercase, an EC shard is one digit `0`..=`5`, and extra segments are
/// refused. Anything else is `None` — a stored key is re-derived and compared,
/// never trusted to point somewhere else.
pub fn parse_chunk_object_key(key: &str) -> Option<ParsedChunkKey> {
    let rest = key.strip_prefix(CHUNK_KEY_PREFIX)?;
    let mut segments = rest.split('/');
    let kind = segments.next()?;
    let dir = segments.next()?;
    let hex = segments.next()?;
    let id = ChunkId::parse(hex).ok()?;
    if dir.len() != 2 || dir != &hex[..2] {
        return None;
    }
    match kind {
        RAW_KIND => {
            if segments.next().is_some() {
                return None;
            }
            Some(ParsedChunkKey { id, shard: None })
        }
        EC_KIND => {
            let shard = segments.next()?;
            if segments.next().is_some() {
                return None;
            }
            let bytes = shard.as_bytes();
            if bytes.len() != 1
                || !(b'0'..=b'5').contains(&bytes[0])
                || bytes[0] > b'0' + MAX_EC_SHARD
            {
                return None;
            }
            Some(ParsedChunkKey {
                id,
                shard: Some(bytes[0] - b'0'),
            })
        }
        _ => None,
    }
}

/// Why a rule list was refused. Rule lists are judged as a whole because a
/// duplicate path is ambiguous, not "last one wins".
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error, PartialEq, Eq)]
pub enum RuleListError {
    #[error(transparent)]
    Path(#[from] PathError),
    #[error("two rules name the same path {path:?}")]
    Duplicate { path: String },
}

/// Validate the paths of one rule table: each normalized, none repeated.
///
/// Order is not policed. Precedence is decided by the longest matching prefix,
/// so a sorted table is a style choice, not a correctness requirement.
pub fn validate_rule_paths<'a, I>(paths: I) -> Result<(), RuleListError>
where
    I: IntoIterator<Item = &'a str>,
{
    let mut seen: Vec<String> = Vec::new();
    for path in paths {
        let normalized = normalize_prefix(path)?;
        if normalized != path {
            return Err(RuleListError::Path(PathError::NotNormalized {
                path: path.to_owned(),
                normalized,
            }));
        }
        if seen.iter().any(|earlier| earlier == path) {
            return Err(RuleListError::Duplicate {
                path: path.to_owned(),
            });
        }
        seen.push(path.to_owned());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn normalizes_to_one_trailing_slash() {
        assert_eq!(normalize_prefix("projects").unwrap(), "projects/");
        assert_eq!(normalize_prefix("projects/").unwrap(), "projects/");
        assert_eq!(normalize_prefix("a/b/c").unwrap(), "a/b/c/");
        assert_eq!(normalize_prefix("").unwrap(), "");
    }

    #[test]
    fn refuses_the_shapes_matching_cannot_survive() {
        assert_eq!(
            normalize_prefix("/projects"),
            Err(PathError::LeadingSlash {
                path: "/projects".into()
            })
        );
        assert_eq!(
            normalize_prefix("a/../b"),
            Err(PathError::DotDot {
                path: "a/../b".into()
            })
        );
        assert_eq!(
            normalize_prefix("a//b"),
            Err(PathError::EmptySegment {
                path: "a//b".into()
            })
        );
        assert_eq!(
            normalize_prefix("a/./b"),
            Err(PathError::EmptySegment {
                path: "a/./b".into()
            })
        );
        assert_eq!(
            normalize_prefix("a\\b"),
            Err(PathError::Backslash {
                path: "a\\b".into()
            })
        );
        assert!(matches!(
            normalize_prefix("a\u{7}b"),
            Err(PathError::ControlChar { .. })
        ));
        assert!(matches!(
            normalize_prefix(&"a".repeat(MAX_PATH_LEN + 1)),
            Err(PathError::TooLong { .. })
        ));
    }

    #[test]
    fn never_trims_whitespace_out_of_a_key() {
        assert!(!is_normalized("archive/ "));
        assert!(is_normalized("my archive/"));
    }

    #[test]
    fn matching_respects_segment_boundaries() {
        assert!(path_is_under("projects/game/main.rs", "projects/"));
        assert!(!path_is_under("projectsx/game", "projects/"));
        assert!(path_is_under("anything", ""));
        assert!(!path_is_under("projects/x", "projects/game/"));
    }

    #[test]
    fn rule_paths_are_checked_as_a_table() {
        assert!(validate_rule_paths(["archive/", "projects/"]).is_ok());
        assert_eq!(
            validate_rule_paths(["projects", "archive/"]),
            Err(RuleListError::Path(PathError::NotNormalized {
                path: "projects".into(),
                normalized: "projects/".into(),
            }))
        );
        assert_eq!(
            validate_rule_paths(["archive/", "archive/"]),
            Err(RuleListError::Duplicate {
                path: "archive/".into()
            })
        );
    }
}

#[cfg(test)]
mod chunk_key_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use s3drive_core::ObjectKey;

    fn id() -> ChunkId {
        ChunkId::parse(&"ab".repeat(32)).unwrap()
    }

    #[test]
    fn a_chunk_id_is_sixty_four_lowercase_hex() {
        let hex = "ab".repeat(32);
        let parsed = ChunkId::parse(&hex).unwrap();
        assert_eq!(parsed.to_hex(), hex);
        assert_eq!(parsed.to_string(), hex);
        assert_eq!(hex.parse::<ChunkId>().unwrap(), parsed);
        let json = serde_json::to_string(&parsed).unwrap();
        assert_eq!(serde_json::from_str::<ChunkId>(&json).unwrap(), parsed);

        assert!(matches!(
            ChunkId::parse(&"ab".repeat(31)),
            Err(ChunkKeyError::IdLength { len: 62, .. })
        ));
        assert!(matches!(
            ChunkId::parse(&format!("{}a", "ab".repeat(32))),
            Err(ChunkKeyError::IdLength { len: 65, .. })
        ));
        assert_eq!(
            ChunkId::parse(&"AB".repeat(32)),
            Err(ChunkKeyError::IdChar { ch: 'A' })
        );
        assert_eq!(
            ChunkId::parse(&"gg".repeat(32)),
            Err(ChunkKeyError::IdChar { ch: 'g' })
        );
        for bad in [
            "",
            "..",
            ".s3drive/",
            "../ab",
            "a/b",
            "ab\u{0}",
            "а".repeat(32).as_str(),
        ] {
            assert!(ChunkId::parse(bad).is_err(), "{bad:?} was accepted");
            assert!(serde_json::from_str::<ChunkId>(&format!("\"{bad}\"")).is_err());
        }
    }

    #[test]
    fn raw_chunk_keys_round_trip() {
        let id = id();
        let hex = id.to_hex();
        let key = chunk_object_key(&id, None).unwrap();
        assert_eq!(key.as_str(), format!("s3drive/chunks/r/ab/{hex}"));
        assert!(key.as_str().starts_with(CHUNK_KEY_PREFIX));
        assert!(key.as_str().len() <= MAX_PATH_LEN);
        assert!(!key.as_str().starts_with(DEFAULT_RESERVED_PREFIX));
        assert_eq!(
            parse_chunk_object_key(key.as_str()),
            Some(ParsedChunkKey {
                id: id.clone(),
                shard: None
            })
        );
    }

    #[test]
    fn ec_shard_keys_round_trip() {
        let id = id();
        let hex = id.to_hex();
        for shard in 0..=MAX_EC_SHARD {
            let key = chunk_object_key(&id, Some(shard)).unwrap();
            assert_eq!(key.as_str(), format!("s3drive/chunks/e/ab/{hex}/{shard}"));
            assert_eq!(
                parse_chunk_object_key(key.as_str()),
                Some(ParsedChunkKey {
                    id: id.clone(),
                    shard: Some(shard)
                })
            );
        }
        assert_eq!(
            chunk_object_key(&id, Some(MAX_EC_SHARD + 1)),
            Err(PoolError::ChunkKey(ChunkKeyError::ShardOutOfRange {
                shard: 6,
                max: MAX_EC_SHARD
            }))
        );
    }

    #[test]
    fn parse_refuses_non_canonical_and_hostile_keys() {
        let hex = "ab".repeat(32);
        let other = "cd".repeat(32);
        let bad = [
            String::new(),
            CHUNK_KEY_PREFIX.to_owned(),
            format!("s3drive/chunks/r/ab/{hex}/"),
            format!("s3drive/chunks/r/ab/{hex}/0"),
            format!("s3drive/chunks/r/ab/{hex}/x"),
            format!("s3drive/chunks/e/ab/{hex}"),
            format!("s3drive/chunks/e/ab/{hex}/6"),
            format!("s3drive/chunks/e/ab/{hex}/00"),
            format!("s3drive/chunks/e/ab/{hex}/-1"),
            format!("s3drive/chunks/e/ab/{hex}/10"),
            format!("s3drive/chunks/e/ab/{hex}/a"),
            format!("s3drive/chunks/r/ab/{}", "AB".repeat(32)),
            format!("s3drive/chunks/r/ab/{}", &hex[..62]),
            format!("s3drive/chunks/r/ab/{hex}a"),
            format!("s3drive/chunks/r/zz/{hex}"),
            format!("s3drive/chunks/r/ab/{other}"),
            format!("s3drive/chunks/x/ab/{hex}"),
            format!(".s3drive/chunks/r/ab/{hex}"),
            format!("/s3drive/chunks/r/ab/{hex}"),
            format!("s3drive/chunks/r/../../{hex}"),
            format!("s3drive/chunks/r/ab/{hex}\u{0}"),
            format!("s3drive/chunks/r/аb/{hex}"),
            "s3drive/chunks/".to_owned() + &"a".repeat(10_000),
        ];
        for raw in bad {
            assert_eq!(parse_chunk_object_key(&raw), None, "{raw:?}");
        }
        assert_eq!(
            parse_chunk_object_key(&format!("s3drive/chunks/r/ab/{hex}")),
            Some(ParsedChunkKey {
                id: id(),
                shard: None
            })
        );
    }

    #[test]
    fn a_control_key_is_never_a_chunk_key() {
        let hex = "ab".repeat(32);
        let control = format!(".s3drive/chunks/r/ab/{hex}");
        assert_eq!(parse_chunk_object_key(&control), None);
        assert!(!CHUNK_KEY_PREFIX.starts_with(DEFAULT_RESERVED_PREFIX));
        assert!(ObjectKey::new(control).is_ok());
    }
}
