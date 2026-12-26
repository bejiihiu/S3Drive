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
//! A `committed` intent bumps `pool_state.seq` in the same transaction: the
//! watermark is what catalog restore compares a snapshot against, so a commit
//! that never moves it would let a stale snapshot look consistent (security
//! review W9 — "`pool_state.seq` really moves on the commit path"). The explicit
//! [`bump_seq`] is exported too, for a caller appending a control-journal record
//! without a piece intent.
//!
//! ## The watermark belongs to the file commits
//!
//! `pool_state.seq` is the control-journal sequence: one `FileCommit` or
//! `FileDelete` record per file operation, written at the seq the file commit
//! bumped. Piece intents settle without touching it — a piece commit bumping
//! the same counter would open seq holes the chained journal refuses (design
//! §4.3; T7's `commit_generation` and `tombstone_file` are the bumpers).
//! [`bump_seq`] stays exported for a caller that appends a control-journal
//! record by itself.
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
