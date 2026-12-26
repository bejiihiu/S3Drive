//! The chunk capacity ledger: what each member holds in pieces, and the bytes
//! promised to pieces that have not landed yet.
//!
//! A reservation is the pool's own promise, never a provider's: no S3 endpoint
//! reserves anything for us, so a piece write that would overfill a member has to
//! be refused here, in sqlite, before a byte leaves the machine.
//!
//! ## One formula, borrowed from `s3drive-capacity`
//!
//! The sum is `s3drive_capacity::free_of` — the same call the pool status and the
//! admission decision make, so two writers racing for the same room cannot
//! disagree with the number the user is shown. This file feeds it the rows and
//! holds the transaction; it does not own a formula:
//!
//! ```text
//! used     = max(capacity.indexed_used, capacity.reported_used)  -- the larger, never the sum
//! reserved = Σ reservations.bytes                               -- plain claims
//! floor    = max(capacity.reserve_floor, the pool's reserve)     -- the larger, never the sum
//! free     = total - used - reserved - floor                     -- saturating, never below zero
//! refused when bytes > free, and the refusal carries { member, need, free }
//! ```
//!
//! ## Where the chunk ledger differs from the whole-object one
//!
//! Every chunk row here is keyed by `(chunk_id, piece_index, member)`: the claim
//! is on one piece of one chunk. The additive schema still carries the v2
//! columns (`reservations.object_key`, `multipart.bytes_reserved`), and the v2
//! `multipart` table stays out of these sums on purpose: a chunk multipart upload
//! reserves each piece as it uploads it, so counting the upload's received bytes
//! again would promise the same room twice. `pending_uploads` in
//! [`MemberCapacityRow`] is therefore zero for the chunk ledger; every byte in
//! flight is already a `reservations` row.
//!
//! ## Why a reservation expires
//!
//! Every claim carries a lease (`reservations.touched_at_ms`) and
//! [`expire`] takes back the ones nobody touched for [`RESERVATION_TTL_MS`]. A
//! long piece write keeps its claim with [`touch`]; a stamp in the future is
//! never swept — clock skew must not free somebody's room.
//!
//! ## `indexed_used` is derived, never authored
//!
//! `capacity.indexed_used` answers one question: what did *we* put on this
//! member. The chunk side owns `chunk_pieces`, so every write path that inserts
//! or deletes a piece row calls [`adjust_indexed`] in the *same* transaction with
//! the piece bytes (raw = `chunks.size`, EC shard = `shard_size(size)`).
//! [`reconcile`] recomputes the number from the piece rows and reports the drift
//! — the safety net for the invariant, not a substitute for the hook.

mod ops;
mod types;

pub use ops::*;
pub use types::*;
