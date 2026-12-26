//! Piece intents: the row written *before* a piece goes to (or leaves) a member.
//!
//! One row of `piece_journal` per piece operation — `write_piece`, `move_piece`,
//! `delete_piece`, `repair_piece`. It is written before the member call and
//! settled after it, so a crash in the window leaves a question recovery can
//! answer by asking the member ("is this physical key there? does its etag still
//! match?") instead of a lost piece or a stray row.
//!
//! `dst_physical` is required at intent time for every op that writes (and
//! `src_physical`/`src_etag` for every op that reads or removes): recovery must
//! never recompute a physical key from a chunk id that may now point at another
//! piece, and a delete under a missing etag would be the unconditional delete the
//! security review forbids. A `delete_piece` intent without a source etag is
//! refused at the door.
//!
//! ## The states, and the only moves between them
//!
//! ```text
//! pending ──► applied ──► committed               (terminal)
//!    │           │
//!    ├──────────►├────────► failed ──► abandoned   (terminal)
//!    │           │            │
//!    │           │            └─────► applied      (the bytes were there after all)
//!    └──────────►└──────────────────► abandoned
//! ```
//!
//! `pending -> applied -> committed` is the happy path, `pending|applied ->
//! failed` is "the member said no", `pending|applied|failed -> abandoned` is
//! "give up", and `failed -> applied` is a later pass finding out that the write
//! did land. Everything else is [`JournalError::InvalidTransition`].
//!
//! A `committed` intent does not touch `pool_state.seq`: the watermark is the
//! control-journal sequence (one `FileCommit` or `FileDelete` record per file
//! operation, written at the seq the file commit bumped), so a piece commit
//! bumping it would open seq holes the chained journal refuses (design §4.3;
//! `commit_generation` and `tombstone_file` are the bumpers). The explicit
//! [`bump_seq`] is exported for a caller appending a control-journal record on
//! its own.
//!
//! ## What the scan is asked, and what it is not
//!
//! [`open_piece_intents`] returns every non-terminal row whose `touched_at_ms`
//! is *outside* the live window: older than the cutoff, or later than `now` (a
//! clock skew that would otherwise keep a dead row live for ever — the same rule
//! the fs journal learned).

mod statements;
mod types;

pub use statements::*;
pub use types::*;
