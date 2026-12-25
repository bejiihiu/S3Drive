//! Writing one object: admission, placement, the member put, the catalog commit.
//!
//! Not implemented yet — this module documents the contract its owner builds, and the
//! store already gives it everything it needs.
//!
//! ## The order, and why it is this order
//!
//! ```text
//! resolve replication (copies, failure domain)     [pool]
//! admission: does anybody have room for these bytes [capacity, through CapacitySource]
//! placement: which member, or the current primary   [Arc<dyn Placement>]
//! begin_intent in the catalog                      (before the bytes move)
//! reserve the bytes on the member                  (or the upload overcommits)
//! member put with the *member's* condition
//! commit_put: object row + locations + release     (one transaction)
//! replica writes, per on_replica_failure
//! ```
//!
//! The intent exists because a crash between the member's `200` and the catalog commit
//! would otherwise leave bytes nobody can route to; the recovery pass
//! ([`crate::recovery`]) settles them ([`s3drive_catalog::federation`] §3.5). The
//! reservation exists because a 40 GiB object in flight must not be invisible to the
//! next admission decision.
//!
//! ## Conditions
//!
//! The condition the layer above sends is a *pool* condition and is translated with
//! [`crate::revision::write_condition`] for the specific member and the specific
//! physical key; the pool's etag is never forwarded. `CreateNew` stays `CreateNew`;
//! `MatchEtag("pN")` becomes `If-Match` with the member's recorded etag after the
//! catalog version has been checked. A condition naming a revision the catalog does
//! not hold is [`s3drive_storage::StorageError::PreconditionFailed`] and no member is
//! asked.
//!
//! ## The signatures this module is expected to provide
//!
//! ```ignore
//! /// One put through the pool: allocation, the member write, the catalog commit.
//! pub async fn put(
//!     store: &FederatedStore,
//!     request: PutRequest,
//!     cancel: CancellationToken,
//! ) -> Result<PutOutcome, StorageError>;
//!
//! /// Remove one object from every copy it has.
//! pub async fn delete(
//!     store: &FederatedStore,
//!     request: DeleteRequest,
//!     cancel: CancellationToken,
//! ) -> Result<(), StorageError>;
//! ```
//!
//! `PutOutcome.revision` is the pool revision from `commit_put` (never the member's
//! etag) and `PutOutcome.size` is the committed size. `on_replica_failure = "degrade"`
//! means a landed primary plus a committed catalog row is a success with
//! `copies_present < copies_expected`; `"fail"` means the primary copy is deleted
//! again and the error is [`s3drive_storage::StorageError::Unavailable`] naming the
//! replica's member.
