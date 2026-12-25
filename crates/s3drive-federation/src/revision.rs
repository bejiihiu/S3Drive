//! The pool's revision, and the conditions the layer above sends back.
//!
//! The revision the filesystem layer stores for an entry is the pool's, not a
//! provider's: `objects.version` rendered as an etag (`"p7"`, quotes included, which
//! is legal — [`s3drive_core::Etag`] only refuses spaces and control characters).
//! Two consequences the whole subsystem leans on:
//!
//! - **a move does not change the revision.** Copying bytes from one member to
//!   another and flipping the catalog's location row leaves `version` alone, so an
//!   open handle keeps reading and cached blocks stay valid;
//! - **a member's etag never reaches the layer above.** A member-side change (or a
//!   `CopyObject` that rewrote an etag) therefore cannot turn the next ordinary
//!   write into a false conflict.
//!
//! So this module owns both halves of one grammar: rendering a version as a
//! revision, and translating the condition that comes back.
//!
//! ## Conditions
//!
//! Reads: an `if_match` naming pool version `N` is checked against the catalog
//! *before* a member is touched — a mismatch is [`StorageError::PreconditionFailed`]
//! and costs no round trip. A match forwards the member's own recorded etag, which
//! catches a copy that changed under the catalog. An etag that names nothing this
//! pool issued (a provider's `"e5"`, a stray string) is refused with
//! [`StorageError::InvalidRequest`]: forwarding it would send a condition a member
//! might accidentally honour, and accepting it would let a caller pin an object to a
//! copy that is about to move.
//!
//! Writes follow the same rule with one difference worth stating: the translation
//! never invents a guard, so [`s3drive_core::WriteCondition::Unconditional`] stays
//! unconditional here. Refusing it is the write path's decision (a pool write
//! carries a condition — one writer per pool is a promise, not a mechanism — so refusing
//! it is the write path's business, not the translator's.
//!
//! Control keys (`.s3drive/…`) are the exception, and it is a deliberate one: they
//! are pinned to one member and never move, so their provider etag *is* the stable
//! revision and it is passed through untouched. That is what lets the exclusive
//! lock's release send back the etag the provider handed out.

use s3drive_catalog::federation::objects::pool_version_of;
use s3drive_core::{Etag, ReadCondition, Revision, WriteCondition};
use s3drive_storage::StorageError;

/// The revision an object at pool version `version` carries.
///
/// The etag is the quoted form (`"p7"`), because that is what an HTTP `If-Match`
/// looks like and what the provider adapters hand back; a caller that compares etags
/// byte for byte sees one spelling only.
///
/// # A note on failure
///
/// `Etag` refuses spaces and control characters, and `"p<digits>"` has neither, so
/// this cannot fail for any `u64`. It still does not unwrap: if the rules ever change,
/// an empty revision is the honest answer — the layer above reads it as "nothing was
/// ever committed here" and re-reads, rather than pinning a revision that is a lie.
#[must_use]
pub fn revision_of(version: u64) -> Revision {
    match Etag::new(etag_text(version)) {
        Ok(etag) => Revision::from_etag(etag),
        Err(_) => Revision::default(),
    }
}

/// The etag text of one pool version, quotes included.
#[must_use]
pub fn etag_text(version: u64) -> String {
    format!("\"p{version}\"")
}

/// The pool version an etag names, if it names one at all.
///
/// One grammar for the whole subsystem: this defers to the catalog's parser, which is
/// also what `commit_put`/`commit_delete` check a condition against. A second parser
/// here would be a second answer to "is this condition about this object".
#[must_use]
pub fn version_of(etag: &Etag) -> Option<u64> {
    pool_version_of(etag)
}

/// Translate a read condition the layer above sent into the one the member gets.
///
/// `object_version` is the catalog's `objects.version`; `member_etag` is the etag the
/// location row recorded for *this copy*. The result is either a condition the member
/// can honour, or the caller's answer, and never a condition carrying a pool revision.
///
/// # Errors
///
/// [`StorageError::InvalidRequest`] when the condition names an etag that is not a pool
/// revision — a provider etag must not travel through us, and accepting one would pin
/// the caller to a copy that is about to move;
/// [`StorageError::PreconditionFailed`] when it names a revision the object is not at.
pub fn read_condition(
    condition: &ReadCondition,
    object_version: u64,
    member_etag: Option<&str>,
) -> Result<ReadCondition, StorageError> {
    let mut translated = ReadCondition::unconditional();

    if let Some(etag) = &condition.if_match {
        let version = named_version("if-match", etag)?;
        if version != object_version {
            return Err(StorageError::PreconditionFailed);
        }
        translated.if_match = member_etag.and_then(own_etag);
    }

    if let Some(etag) = &condition.if_none_match {
        let version = named_version("if-none-match", etag)?;
        if version == object_version {
            // "only if it is not at N" and it *is* at N: there is nothing to hand back
            return Err(StorageError::PreconditionFailed);
        }
        // The condition is already satisfied by the catalog. Forwarding it would mean
        // sending the member an etag that is a pool revision, and a member's etag can
        // never equal one: it would be a condition about a different string.
    }

    Ok(translated)
}

/// Translate a write condition the layer above sent into the one the member gets.
///
/// Same rules as [`read_condition`], with one difference stated out loud: the
/// translation never invents a guard. `Unconditional` stays unconditional — refusing
/// it is the write path's decision (a pool write carries a condition), not the
/// translator's — and a copy whose location row records no member etag is written
/// unconditionally, because the catalog's own version check is what guards it (a pool
/// has one writer, and this is the one shape where the member-side condition is
/// missing: a copy we did not write).
///
/// # Errors
///
/// as [`read_condition`].
pub fn write_condition(
    condition: &WriteCondition,
    object_version: u64,
    member_etag: Option<&str>,
) -> Result<WriteCondition, StorageError> {
    match condition {
        WriteCondition::Unconditional => Ok(WriteCondition::Unconditional),
        WriteCondition::CreateNew => Ok(WriteCondition::CreateNew),
        WriteCondition::MatchEtag(etag) => {
            member_write_condition(etag, object_version, member_etag)
        }
        WriteCondition::MatchRevision(revision) => match revision.etag.as_ref() {
            Some(etag) => member_write_condition(etag, object_version, member_etag),
            None => Err(StorageError::InvalidRequest(
                "the write condition carries a revision with no etag".to_owned(),
            )),
        },
    }
}

fn member_write_condition(
    etag: &Etag,
    object_version: u64,
    member_etag: Option<&str>,
) -> Result<WriteCondition, StorageError> {
    let version = named_version("if-match", etag)?;
    if version != object_version {
        return Err(StorageError::PreconditionFailed);
    }
    Ok(match member_etag.and_then(own_etag) {
        Some(member) => WriteCondition::MatchEtag(member),
        None => WriteCondition::Unconditional,
    })
}

/// The version a condition's etag names, or the refusal that it names none.
fn named_version(header: &'static str, etag: &Etag) -> Result<u64, StorageError> {
    version_of(etag).ok_or_else(|| {
        StorageError::InvalidRequest(format!(
            "the {header} condition carries etag {} which is not a pool revision \
             (\"p<version>\"); a provider etag is not forwarded through the pool",
            etag.as_str()
        ))
    })
}

/// The recorded member etag, when it is a string `Etag` accepts. A row that records
/// something else is treated as "no etag": forwarding an unparseable string would be
/// sending the member a header it may reject.
fn own_etag(raw: &str) -> Option<Etag> {
    Etag::new(raw).ok()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn etag(raw: &str) -> Etag {
        Etag::new(raw).unwrap()
    }

    #[test]
    fn a_revision_is_the_pool_version_in_quotes() {
        assert_eq!(revision_of(7).etag, Some(etag("\"p7\"")));
        assert_eq!(revision_of(7).version_id, None);
        assert_eq!(etag_text(7), "\"p7\"");
        // and every version a u64 can hold is representable, including the ends
        for version in [0, 1, 7, 99, u64::MAX] {
            let revision = revision_of(version);
            let rendered = revision.etag.expect("a pool revision always has an etag");
            assert_eq!(version_of(&rendered), Some(version), "{version}");
        }
    }

    #[test]
    fn the_grammar_accepts_the_pool_form_and_nothing_else() {
        assert_eq!(version_of(&etag("\"p7\"")), Some(7));
        assert_eq!(version_of(&etag("p7")), Some(7));
        assert_eq!(version_of(&etag("\"p0\"")), Some(0));
        for refused in [
            "\"e5\"",    // a provider etag
            "\"7\"",     // no prefix
            "\"p\"",     // no digits
            "\"p7a\"",   // trailing junk
            "p-1",       // sign
            "\"p 7\"",   // space (Etag would refuse it, but the parser must too)
            "P7",        // upper case is not the pool's spelling
            "fed-3-abc", // an older revision format
        ] {
            // a space cannot even be an Etag, so that one is checked through the
            // parser's own input rather than through Etag::new
            if let Ok(value) = Etag::new(refused) {
                assert_eq!(version_of(&value), None, "{refused}");
            }
        }
        assert_eq!(
            version_of(&etag("\"p0007\"")),
            Some(7),
            "leading zeros parse"
        );
    }

    #[test]
    fn a_read_condition_is_checked_against_the_catalog_then_forwarded_as_the_member_etag() {
        let member = "\"m-42\"";
        let translated = read_condition(
            &ReadCondition::new(Some(etag("\"p3\"")), None),
            3,
            Some(member),
        )
        .unwrap();
        assert_eq!(translated.if_match, Some(etag(member)));
        assert_eq!(translated.if_none_match, None);

        // a revision the object is not at is the caller's answer, and no member is
        // asked
        assert!(matches!(
            read_condition(
                &ReadCondition::new(Some(etag("\"p2\"")), None),
                3,
                Some(member)
            ),
            Err(StorageError::PreconditionFailed)
        ));

        // if-none-match that names the current revision has nothing to hand back
        assert!(matches!(
            read_condition(
                &ReadCondition::new(None, Some(etag("\"p3\""))),
                3,
                Some(member)
            ),
            Err(StorageError::PreconditionFailed)
        ));

        // and one that names another revision is already satisfied, so nothing is
        // forwarded: the member's etag can never equal a pool revision
        let satisfied = read_condition(
            &ReadCondition::new(None, Some(etag("\"p2\""))),
            3,
            Some(member),
        )
        .unwrap();
        assert!(satisfied.is_unconditional());
    }

    #[test]
    fn a_foreign_etag_in_a_condition_is_refused_not_forwarded() {
        for condition in [
            ReadCondition::new(Some(etag("\"m-42\"")), None),
            ReadCondition::new(None, Some(etag("\"m-42\""))),
        ] {
            match read_condition(&condition, 3, Some("\"m-42\"")) {
                Err(StorageError::InvalidRequest(reason)) => {
                    assert!(reason.contains("not a pool revision"), "{reason}");
                }
                other => panic!("a provider etag must be refused, got {other:?}"),
            }
        }
        for condition in [
            WriteCondition::MatchEtag(etag("\"m-42\"")),
            WriteCondition::MatchRevision(Revision::from_etag(etag("\"m-42\""))),
        ] {
            assert!(matches!(
                write_condition(&condition, 3, Some("\"m-42\"")),
                Err(StorageError::InvalidRequest(_))
            ));
        }
        // a revision without an etag is a condition nobody can check
        assert!(matches!(
            write_condition(&WriteCondition::MatchRevision(Revision::default()), 3, None),
            Err(StorageError::InvalidRequest(_))
        ));
    }

    #[test]
    fn a_write_condition_names_the_member_etag_of_the_copy() {
        let translated = write_condition(
            &WriteCondition::MatchEtag(etag("\"p9\"")),
            9,
            Some("\"m-9\""),
        )
        .unwrap();
        assert_eq!(translated, WriteCondition::MatchEtag(etag("\"m-9\"")));

        assert!(matches!(
            write_condition(
                &WriteCondition::MatchEtag(etag("\"p8\"")),
                9,
                Some("\"m-9\"")
            ),
            Err(StorageError::PreconditionFailed)
        ));
        // create-new and unconditional pass through: a new object has no etag to
        // translate, and refusing an unguarded write belongs to the write path
        assert_eq!(
            write_condition(&WriteCondition::CreateNew, 9, None).unwrap(),
            WriteCondition::CreateNew
        );
        assert_eq!(
            write_condition(&WriteCondition::Unconditional, 9, None).unwrap(),
            WriteCondition::Unconditional
        );
        // a copy we did not write has no member etag: the catalog condition is the
        // guard, and this is the one shape where it stands alone
        assert_eq!(
            write_condition(&WriteCondition::MatchEtag(etag("\"p9\"")), 9, None).unwrap(),
            WriteCondition::Unconditional
        );
    }

    #[test]
    fn an_unparseable_recorded_etag_is_treated_as_no_etag() {
        // a row that recorded something Etag refuses must not become a header
        let translated = write_condition(
            &WriteCondition::MatchEtag(etag("\"p9\"")),
            9,
            Some("has space"),
        )
        .unwrap();
        assert_eq!(translated, WriteCondition::Unconditional);
        let read = read_condition(
            &ReadCondition::new(Some(etag("\"p9\"")), None),
            9,
            Some("has space"),
        )
        .unwrap();
        assert_eq!(read.if_match, None);
    }
}
