//! The pool rebalancer: the piece plan, the throttle, the drain step, and one
//! piece move.
//!
//! This crate decides *what* to move, *how fast*, and then does it without ever
//! risking the bytes:
//!
//! - [`piece::plan_balance`] turns a capacity view and a piece scan into a
//!   deterministic list of piece moves, even-ing out each member's share of the
//!   pool — with a [`piece::SkipReason`] for every candidate it left alone, so a
//!   `--dry-run` can explain itself without prose;
//! - [`Throttle`] bounds how many moves run at once and how many bytes per second a
//!   run may pull, sleeping on the tokio timer only while an operation actually
//!   waits — no background task and no ticker;
//! - [`drain_step`] reads what the catalog knows about a member being removed and
//!   returns the one legal next lifecycle state, refusing to detach a member that
//!   still holds bytes;
//! - [`piece::execute_move`] carries one piece from one member to another: read
//!   the source piece, verify it against its checksum, write created-new, verify,
//!   swap the catalog row in one transaction, and only then delete the source —
//!   with every crash window settled by looking at what a member actually holds.
//!
//! ## What this crate does not do
//!
//! - no timer of its own beyond the throttle's wait, and no daemon: every entry
//!   point is one explicit call;
//! - no placement: it executes moves a plan (or a repair task) already decided;
//! - no routing and no read path: it touches two members of a pool and the pool's
//!   catalog, and nothing above the store sees it.

#![warn(missing_docs)]

mod drain;
mod error;
mod r#move;
mod observer;
mod piece_drain;
mod piece_move;
mod piece_plan;
mod plan;
mod throttle;
mod view;

pub mod piece;

pub use drain::{DrainNext, DrainProgress, DrainState, drain_step};
pub use error::RebalanceError;
pub use r#move::{
    DEFAULT_PART_SIZE, DEFAULT_READ_BUFFER, LandedCopy, MoveCtx, MoveError, MoveKind, MoveOptions,
    MoveOutcome, Verification, VerifyMode,
};
pub use observer::{CallObserver, CallOutcome};
pub use piece::{
    BalancePlan as PieceBalancePlan, DrainPlan as PieceDrainPlan, MoveRequest as PieceMoveRequest,
    PieceDrainFailure, PieceDrainOptions, PieceDrainProgress, PieceMemberFacts, PieceMoveOutcome,
    PieceScan, SkipReason as PieceSkipReason, drain_step as piece_drain_step,
    execute_move as piece_execute_move, plan_balance as piece_plan_balance,
    plan_drain as piece_plan_drain,
};
pub use plan::{BalancePolicy, DEFAULT_MAX_BYTES, DEFAULT_MAX_MOVES, MemberFill, RunLimit};
pub use throttle::{
    DEFAULT_BYTES_PER_SECOND, DEFAULT_MAX_CONCURRENT, Permit, Throttle, ThrottleConfig,
    ThrottleConfigError, ThrottleError,
};
pub use view::{CapacityView, MemberView};
