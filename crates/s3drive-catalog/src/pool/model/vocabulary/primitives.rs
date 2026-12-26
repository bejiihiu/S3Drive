//! The pool catalog's basic vocabulary: key/member validation, the escaped
//! spelling an error shows, and the `algorithm:value` checksum type.

use std::fmt;

use serde::{Deserialize, Serialize};

use super::super::super::error::{CatalogError, Result};

/// The longest key the pool accepts.
///
/// S3 itself allows 1024 bytes; a longer key cannot be honoured by at least one
/// member of any pool, so the catalog refuses it at the door instead of failing a
/// write after the bytes have been sent.
pub const MAX_KEY_BYTES: usize = 1024;

/// The longest pool name the catalog accepts.
pub const MAX_POOL_NAME_CHARS: usize = 64;

/// Refuse a plain key this catalog cannot hold: empty, over [`MAX_KEY_BYTES`],
/// or carrying a control character.
///
/// This is the loose spelling the v2 rows and the member prefix use; logical
/// chunk file keys go through the stricter `validate_key` (no empty/`.`/`..`
/// segments, no backslash).
///
/// # Errors
///
/// [`CatalogError::InvalidKey`] naming `field` and the offending value.
pub fn validate_text_key(field: &'static str, value: &str) -> Result<()> {
    if value.is_empty() {
        return Err(invalid_key(field, value, "it is empty"));
    }
    if value.len() > MAX_KEY_BYTES {
        return Err(invalid_key(field, value, "it is longer than 1024 bytes"));
    }
    if value.chars().any(char::is_control) {
        return Err(invalid_key(field, value, "it carries a control character"));
    }
    Ok(())
}

/// Refuse a member id that is not `[a-z0-9._-]{1,32}`.
///
/// This is the pool crate's own spelling of a member id; checking it here means a
/// catalog written through this crate can never hold an id the pool would refuse
/// to read back, and a CLI never has to guess which half was wrong.
///
/// # Errors
///
/// [`CatalogError::InvalidMemberId`] naming the offending value.
pub fn validate_member_id(value: &str) -> Result<()> {
    let mut chars = value.chars();
    let Some(first) = chars.next() else {
        return Err(CatalogError::InvalidMemberId {
            value: shown(value),
            reason: "it is empty",
        });
    };
    let allowed =
        |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '.' | '_' | '-');
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return Err(CatalogError::InvalidMemberId {
            value: shown(value),
            reason: "it must start with a lowercase letter or a digit",
        });
    }
    if value.len() > 32 {
        return Err(CatalogError::InvalidMemberId {
            value: shown(value),
            reason: "it is longer than 32 characters",
        });
    }
    if !value.chars().all(allowed) {
        return Err(CatalogError::InvalidMemberId {
            value: shown(value),
            reason: "it may only hold a-z, 0-9, '.', '_' and '-'",
        });
    }
    Ok(())
}

/// Escape and shorten a value so it is safe to put in an error, a log line or a
/// report. Control characters become their `\u{..}` form; long values are cut.
pub fn shown(value: &str) -> String {
    const LIMIT: usize = 60;
    let mut out = String::with_capacity(value.len() + 2);
    for (index, c) in value.chars().enumerate() {
        if index == LIMIT {
            out.push('…');
            break;
        }
        if c.is_control() {
            out.extend(c.escape_debug());
        } else {
            out.push(c);
        }
    }
    format!("{out:?}")
}

pub(crate) fn invalid_key(field: &'static str, value: &str, reason: &'static str) -> CatalogError {
    CatalogError::InvalidKey {
        field,
        value: shown(value),
        reason,
    }
}

/// A content checksum, stored as `algorithm:value`.
///
/// The algorithm tag travels with the value because a pool mixes members that
/// report different ones (SHA-256 locally, CRC32C from one provider, a composite
/// checksum for a multipart object); a bare digest would be unverifiable.
///
/// The *value* is the algorithm's wire form — the base64 spelling an
/// `x-amz-checksum-<algorithm>` header carries (see `s3drive_core::Checksum`).
/// The row keeps it as a string because a catalog can outlive a build: a value
/// written by an older release has to be *readable* before it can be judged, and
/// [`Checksum::to_core`] is where the judgement happens.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Checksum {
    /// Algorithm tag, `[a-z0-9]{1,32}` (`sha256`, `crc32c`, ...).
    pub algorithm: String,
    /// The digest in the algorithm's wire form (base64), exactly as the member or
    /// the hasher spelled it.
    pub value: String,
}

/// Why a stored digest cannot be compared with one this build computes.
///
/// Two cases, and only one of them is a defect: a tag this build has no algorithm
/// for is *unverifiable* (the caller carries on without a check), while a value in
/// the wrong shape is a refusal. Neither is ever "re-encode it and see": a digest
/// compared in two spellings would pass or fail by accident.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DigestShape {
    /// The tag names an algorithm this build cannot compute.
    #[error("this build has no {0} checksum")]
    UnknownAlgorithm(String),
    /// The value is not the wire form its algorithm requires.
    #[error("{value:?} is not the wire form of {algorithm} (expected {expected})")]
    NotWire {
        /// The algorithm the row names.
        algorithm: s3drive_core::ChecksumAlgorithm,
        /// What the row holds.
        value: String,
        /// What that algorithm's value looks like.
        expected: String,
    },
}

impl Checksum {
    /// Read a stored `algorithm:value`, splitting on the first colon so a value
    /// that contains one still round-trips.
    ///
    /// # Errors
    ///
    /// [`CatalogError::InvalidChecksum`] when the tag or the value is empty,
    /// the tag is not `[a-z0-9]`, or either half carries a control character.
    pub fn parse(text: &str) -> Result<Self> {
        let refused = |reason| CatalogError::InvalidChecksum {
            value: shown(text),
            reason,
        };
        let (algorithm, value) = text
            .split_once(':')
            .ok_or_else(|| refused("it is not `algorithm:value`"))?;
        if algorithm.is_empty() {
            return Err(refused("the algorithm tag is empty"));
        }
        if algorithm.len() > 32
            || !algorithm
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        {
            return Err(refused("the algorithm tag is not a-z0-9 (at most 32)"));
        }
        if value.is_empty() {
            return Err(refused("the value is empty"));
        }
        if value.chars().any(|c| c.is_control() || c.is_whitespace()) {
            return Err(refused("the value carries a control character or a space"));
        }
        Ok(Self {
            algorithm: algorithm.to_owned(),
            value: value.to_owned(),
        })
    }

    /// Read an optional stored checksum (`NULL` stays `None`).
    ///
    /// # Errors
    ///
    /// as [`Checksum::parse`].
    pub fn parse_optional(text: Option<&str>) -> Result<Option<Self>> {
        text.map(Self::parse).transpose()
    }

    /// The row to store for a checksum this build computed: the tag in the catalog's
    /// lower-case spelling, the value exactly as the wire carries it.
    #[must_use]
    pub fn from_core(checksum: &s3drive_core::Checksum) -> Self {
        let algorithm = checksum.clone().algorithm();
        Self {
            algorithm: algorithm.to_string().to_ascii_lowercase(),
            value: checksum.value().to_owned(),
        }
    }

    /// The provider checksum this row names, or why it is not one this build can read.
    ///
    /// # Errors
    ///
    /// [`DigestShape::UnknownAlgorithm`] when the tag is one this build has no
    /// algorithm for, [`DigestShape::NotWire`] when the value is not that
    /// algorithm's base64 wire form (a hex digest stored by an older build, say).
    pub fn to_core(&self) -> std::result::Result<s3drive_core::Checksum, DigestShape> {
        let algorithm = s3drive_core::algorithm_of_tag(&self.algorithm).ok_or_else(|| {
            DigestShape::UnknownAlgorithm(self.algorithm.trim().to_ascii_uppercase())
        })?;
        s3drive_core::Checksum::new(algorithm, self.value.clone()).map_err(|_| {
            DigestShape::NotWire {
                algorithm,
                value: self.value.clone(),
                expected: algorithm.wire_form(),
            }
        })
    }
}

impl fmt::Display for Checksum {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.algorithm, self.value)
    }
}
