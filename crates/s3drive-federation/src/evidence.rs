//! Is the object at a destination the one we wrote?
//!
//! One question, asked in two places and answered the same way both times: the write path
//! asks it when a member's `put` answered with an error (or not at all), and the recovery
//! pass asks it when it settles an intent a crash left behind (§3.5). Getting two answers
//! for one destination would be a bug of its own — "the write said no, the pass said yes"
//! is exactly the shape that leaves bytes nobody owns.
//!
//! The evidence, strongest first:
//!
//! 1. **the whole-object digest**, when the member reports one and the write recorded one.
//!    Equal is proof the bytes are ours, different is proof they are not;
//! 2. **the size**, when nothing stronger is available: a member stores what it was given,
//!    so a destination of another size cannot be holding our bytes;
//! 3. **the member etag the catalog already recorded** for that copy. It is the one thing
//!    that tells a same-size destination apart: if the catalog recorded an etag before
//!    this write, then bytes of our size at that key may well be the *previous* revision,
//!    and a member that reports no digest cannot prove otherwise. No recorded etag (a key
//!    that was not there, or a copy nobody wrote) means a same-size object is what we put.
//!
//! What the answer is *not* allowed to be is "delete it": a destination holding something
//! else is left where it is, whatever the verdict says.

use s3drive_catalog::federation::Checksum as StoredChecksum;
use s3drive_core::{Checksum as CoreChecksum, ObjectMetadata};

/// What the write recorded about the bytes it sent to a destination.
///
/// All three fields are what the *pool* knows: the intent row outlives the process, so
/// this is the same information recovery has when it asks the member hours later.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Claim<'a> {
    /// The size the write sent, when it knew it before the call.
    pub(crate) size: Option<u64>,
    /// The whole-object digest the write computed over the bytes.
    pub(crate) checksum: Option<&'a StoredChecksum>,
    /// The member etag the catalog recorded for this copy before the write — `Some` means
    /// the destination held something already.
    pub(crate) recorded_etag: Option<&'a str>,
}

/// What the destination is holding, as far as the pool can prove.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// These are the bytes this write put there. `size` is what the catalog must record:
    /// the size the write recorded when it knows it, never the member's own number — a
    /// member that lies about the size of the object it holds does not get to decide what
    /// the catalog says.
    Ours {
        /// the size to record
        size: u64,
        /// the member's version stamp for those bytes
        member_etag: Option<String>,
    },
    /// The destination holds different content of a size we know — the previous revision,
    /// or a write that lost. Our bytes are provably not there, so the attempt is over; the
    /// bytes that *are* there are left alone.
    Superseded(String),
    /// The destination holds something we cannot identify: another size, or same-size
    /// bytes whose content we cannot compare. Not ours, not deletable, and not decidable
    /// by this pass — a human (or `pool verify`) has to look.
    Foreign(String),
    /// The member did not answer, so it has said nothing about the bytes.
    Unknown(String),
}

/// Decide what a destination's `head` answer says about the bytes a write sent.
///
/// `answer` is the member's metadata for the destination key; `claim` is what the pool
/// recorded before and during the write.
pub(crate) fn land(answer: &ObjectMetadata, claim: &Claim<'_>) -> Verdict {
    let member_etag = answer
        .revision
        .etag
        .as_ref()
        .map(|etag| etag.as_str().to_owned());
    // the digest is the only field that describes the *content*, so it decides first
    if let (Some(wanted), Some(got)) = (claim.checksum, answer.checksum.as_ref()) {
        if !same_checksum(wanted, got) {
            return Verdict::Superseded(format!(
                "the destination holds {} bytes whose digest is not the one this write sent",
                answer.size
            ));
        }
        // the digest matched, so the bytes are ours whatever the member says about the
        // size: a size is a weaker fact than a content hash, and trusting it over the hash
        // is how a member that lies about sizes strands a write that really landed
        let size = claim.size.unwrap_or(answer.size);
        if claim.size.is_some_and(|wanted| wanted != answer.size) {
            tracing::warn!(
                recorded = size,
                member_says = answer.size,
                "the member reports a different size for bytes whose digest is this write's; \
                 the catalog records the size this write sent"
            );
        }
        return Verdict::Ours { size, member_etag };
    }
    if let Some(wanted) = claim.size
        && wanted != answer.size
    {
        return Verdict::Foreign(format!(
            "the destination holds {} bytes, the write expected {wanted}",
            answer.size
        ));
    }
    // no digest to compare, so the recorded etag is the only thing that says whether these
    // bytes could be the previous revision of the same size
    if let Some(recorded) = claim.recorded_etag {
        let now = member_etag.as_deref().unwrap_or("(no etag)");
        if now != recorded {
            return Verdict::Unknown(format!(
                "the member reports no digest, the destination is the size the write sent, \
                 and the catalog recorded a different member etag for this copy ({recorded} \
                 then, {now} now): the bytes may be the previous revision"
            ));
        }
    }
    Verdict::Ours {
        size: claim.size.unwrap_or(answer.size),
        member_etag,
    }
}

/// Does the member's checksum describe the same bytes the write recorded?
///
/// The comparison is wire against wire: the same algorithm tag and the same value in its
/// wire form. A tag this build cannot map is "not the same bytes" — a digest nobody can
/// compare is not a proof, and treating it as one would bless whatever is there.
pub(crate) fn same_checksum(wanted: &StoredChecksum, got: &CoreChecksum) -> bool {
    let algorithm = got.clone().algorithm();
    s3drive_core::algorithm_of_tag(&wanted.algorithm) == Some(algorithm)
        && wanted.value == got.value()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use s3drive_core::{Checksum, ChecksumAlgorithm, Etag, ObjectKey, Revision};

    use super::*;

    fn digest(bytes: &[u8]) -> CoreChecksum {
        use sha2::Digest as _;
        Checksum::from_digest(ChecksumAlgorithm::Sha256, &sha2::Sha256::digest(bytes)).unwrap()
    }

    fn answer(size: u64, etag: &str, checksum: Option<CoreChecksum>) -> ObjectMetadata {
        let mut metadata = ObjectMetadata::new(
            ObjectKey::new("docs/a.txt").unwrap(),
            size,
            Revision::from_etag(Etag::new(etag).unwrap()),
        );
        metadata.checksum = checksum;
        metadata
    }

    #[test]
    fn a_matching_digest_wins_over_a_member_that_lies_about_the_size() {
        let ours = digest(b"0123456789abcdef");
        let stored = StoredChecksum::from_core(&ours);
        let claim = Claim {
            size: Some(16),
            checksum: Some(&stored),
            recorded_etag: None,
        };

        let verdict = land(&answer(8, "\"m1\"", Some(ours)), &claim);

        assert_eq!(
            verdict,
            Verdict::Ours {
                size: 16,
                member_etag: Some("\"m1\"".to_owned())
            }
        );
    }

    #[test]
    fn a_different_digest_is_the_previous_revision_not_ours() {
        let ours = digest(b"0123456789abcdef");
        let stored = StoredChecksum::from_core(&ours);
        let claim = Claim {
            size: Some(16),
            checksum: Some(&stored),
            recorded_etag: Some("\"old\""),
        };

        let verdict = land(
            &answer(16, "\"old\"", Some(digest(b"fedcba9876543210"))),
            &claim,
        );

        assert!(
            matches!(verdict, Verdict::Superseded(_)),
            "proof that the content is not ours is a settled attempt, not an open question: \
             {verdict:?}"
        );
    }

    #[test]
    fn another_size_with_no_digest_is_somebody_elses_object() {
        let claim = Claim {
            size: Some(8),
            checksum: None,
            recorded_etag: None,
        };

        let verdict = land(&answer(4_096, "\"m1\"", None), &claim);

        assert!(matches!(verdict, Verdict::Foreign(_)), "{verdict:?}");
    }

    #[test]
    fn the_same_size_with_a_recorded_etag_and_no_digest_proves_nothing() {
        let claim = Claim {
            size: Some(16),
            checksum: None,
            recorded_etag: Some("\"old\""),
        };

        let verdict = land(&answer(16, "\"new\"", None), &claim);

        assert!(
            matches!(verdict, Verdict::Unknown(_)),
            "same-size bytes behind a different member etag may be the previous revision: \
             {verdict:?}"
        );
    }

    #[test]
    fn a_size_that_matches_a_key_nothing_was_recorded_for_is_what_we_put() {
        let claim = Claim {
            size: Some(16),
            checksum: None,
            recorded_etag: None,
        };

        assert_eq!(
            land(&answer(16, "\"m7\"", None), &claim),
            Verdict::Ours {
                size: 16,
                member_etag: Some("\"m7\"".to_owned())
            }
        );
    }
}
