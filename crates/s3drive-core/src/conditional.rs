//! Conditional read/write headers as value types.
//!
//! Writes: `CreateNew` maps to `If-None-Match: *`, matching an etag/revision
//! maps to `If-Match: <etag>`. On multipart uploads the condition belongs on
//! the complete call, not on create -- the adapter enforces that, these
//! types just carry the intent. A failed precondition (412) is terminal and
//! a conditional conflict (409) has operation-specific handling upstream;
//! neither is retried blindly here.

use serde::{Deserialize, Serialize};

use crate::error::CoreError;
use crate::ids::{Etag, Revision};

/// Precondition for a write (put, conditional complete, copy destination).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum WriteCondition {
    /// No precondition: last writer wins.
    #[default]
    Unconditional,
    /// Object must not exist yet (`If-None-Match: *`).
    CreateNew,
    /// Object must currently carry this etag (`If-Match`).
    MatchEtag(Etag),
    /// Object must still be at this revision; the revision's etag is sent.
    MatchRevision(Revision),
}

impl WriteCondition {
    pub fn match_revision(revision: Revision) -> Result<Self, CoreError> {
        if revision.etag.is_none() {
            return Err(CoreError::MissingEtagForMatch);
        }
        Ok(Self::MatchRevision(revision))
    }

    pub fn is_create_new(&self) -> bool {
        matches!(self, Self::CreateNew)
    }

    /// Etag to send as `If-Match`, if this condition has one.
    pub fn if_match_etag(&self) -> Result<Option<&Etag>, CoreError> {
        match self {
            Self::Unconditional | Self::CreateNew => Ok(None),
            Self::MatchEtag(etag) => Ok(Some(etag)),
            Self::MatchRevision(revision) => revision.etag.as_ref().map_or_else(
                || Err(CoreError::MissingEtagForMatch),
                |etag| Ok(Some(etag)),
            ),
        }
    }
}

/// Preconditions for a read/head: return the object only if its etag
/// matches / does not match. Both fields empty means unconditional.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadCondition {
    pub if_match: Option<Etag>,
    pub if_none_match: Option<Etag>,
}

impl ReadCondition {
    pub fn new(if_match: Option<Etag>, if_none_match: Option<Etag>) -> Self {
        Self {
            if_match,
            if_none_match,
        }
    }

    pub fn unconditional() -> Self {
        Self::default()
    }

    pub fn is_unconditional(&self) -> bool {
        self.if_match.is_none() && self.if_none_match.is_none()
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn write_condition_maps_to_headers() {
        assert_eq!(WriteCondition::Unconditional.if_match_etag().unwrap(), None);
        assert!(WriteCondition::CreateNew.is_create_new());
        let etag = Etag::new("\"v1\"").unwrap();
        assert_eq!(
            WriteCondition::MatchEtag(etag.clone())
                .if_match_etag()
                .unwrap(),
            Some(&etag)
        );
        let by_revision =
            WriteCondition::match_revision(Revision::from_etag(etag.clone())).unwrap();
        assert_eq!(by_revision.if_match_etag().unwrap(), Some(&etag));
    }

    #[test]
    fn matching_etagless_revision_is_rejected() {
        assert_eq!(
            WriteCondition::match_revision(Revision::default()),
            Err(CoreError::MissingEtagForMatch)
        );
        let sneaky = WriteCondition::MatchRevision(Revision::default());
        assert_eq!(sneaky.if_match_etag(), Err(CoreError::MissingEtagForMatch));
    }

    #[test]
    fn read_condition_defaults_unconditional() {
        assert!(ReadCondition::default().is_unconditional());
        assert!(ReadCondition::unconditional().is_unconditional());
        let condition = ReadCondition::new(Some(Etag::new("\"a\"").unwrap()), None);
        assert!(!condition.is_unconditional());
    }
}
