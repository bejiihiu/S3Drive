//! Settling what a crash left behind in the pool's journal.
//!
//! Not implemented yet — this module documents the contract its owner builds.
//!
//! Every write commits in two halves that cannot be made atomic: the bytes land on a
//! member, and then the catalog records where they landed. An intent row written
//! *before* the member call is what makes the gap recoverable, and this pass is what
//! reads those rows and decides, per row, whether the object landed or not.
//!
//! ## The decision, per stale intent
//!
//! `head` the destination (or, when the row names a source as well, both sides) and:
//!
//! ```text
//! NotFound                      -> roll back (nothing landed; release the reservation)
//! Found, size != bytes          -> roll back, flag it, do NOT delete: it is not ours
//! Found, checksum == ours       -> roll forward (apply the commit)
//! Found, checksum unknown       -> place/replicate with a matching size and no
//!                                  recorded member etag: roll forward, mark unverified
//!                                  (deleting a user's object to punish a lost checksum
//!                                  is the worse failure)
//! ```
//!
//! Rolling *back* deletes the destination only when our own checksum matches it; that
//! single rule is what keeps a recovery pass from deleting somebody else's object.
//!
//! ## What it must promise
//!
//! - **idempotent**: running it twice changes nothing the second time, because every
//!   decision is taken from rows and a member answer, never from an in-memory plan;
//! - **bounded**: a stale scan is a query with a cutoff (`touched_at_ms` older than
//!   the freshness window, future stamps included), not a walk of every member;
//! - **no timers and no daemon**: it is one explicit call on the mount path, before
//!   the drive letter exists, returning a per-operation report the way
//!   `FileEngine::recover` does;
//! - **a dead member costs the remote half, not the mount**: a member that does not
//!   answer leaves its intents open for the next pass rather than failing the mount.
//!
//! ## The signatures this module is expected to provide
//!
//! ```ignore
//! pub struct RecoveryReport {
//!     pub settled: Vec<u64>,      // journal seqs rolled forward
//!     pub rolled_back: Vec<u64>,  // journal seqs rolled back
//!     pub failed: Vec<(u64, String)>,
//!     pub flagged: Vec<(u64, String)>, // something at the destination is not ours
//! }
//!
//! pub async fn recover(
//!     store: &FederatedStore,
//!     stale_before_ms: u64,
//!     now_ms: u64,
//!     cancel: CancellationToken,
//! ) -> Result<RecoveryReport, StoreError>;
//! ```
