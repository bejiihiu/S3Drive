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
//! carries a condition, §11), not the translator's.
//!
//! Control keys (`.s3drive/…`) are the exception, and it is a deliberate one: they
//! are pinned to one member and never move, so their provider etag *is* the stable
//! revision and it is passed through untouched. That is what lets the exclusive
//! lock's release send back the etag the provider handed out.
