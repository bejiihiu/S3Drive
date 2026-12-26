//! The pool rebalancer: the plan, the throttle, the drain step, and one move.
//!
//! This crate decides *what* to move, *how fast*, and then does it without ever
//! risking the bytes. It has five jobs:
//!
//! - [`plan_balance`] turns a capacity view and a scan of where copies live into a
//!   deterministic list of moves (and cheap drops of redundant copies), even-ing out
//!   each member's share of the pool — with a [`SkipReason`] for every candidate it
//!   left alone, so a `--dry-run` can explain itself without prose;
//! - [`Throttle`] bounds how many moves run at once and how many bytes per second a
//!   run may pull, sleeping on the tokio timer only while an operation actually
//!   waits — no background task and no ticker;
//! - [`drain_step`] reads what the catalog knows about a member being removed and
//!   returns the one legal next lifecycle state, refusing to detach a member that
//!   still holds bytes;
//! - [`execute_move`] carries one object from one member to another: read under the
//!   source's etag, write created-new, verify, swap the catalog's reference in one
//!   transaction, and only then delete the source — with every crash window settled
//!   by looking at what a member actually holds;
//! - [`execute_drop`] deletes a redundant copy instead of moving it: journal the
//!   intent, re-check that the copies left behind still keep the object's promise
//!   (copy count and failure domains), delete the copy under its recorded etag, and
//!   settle the row and the ledger in one transaction.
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
    DEFAULT_PART_SIZE, DEFAULT_READ_BUFFER, DropError, DropOutcome, LandedCopy, MoveCtx, MoveError,
    MoveKind, MoveOptions, MoveOutcome, Verification, VerifyMode, execute_drop, execute_move,
};
pub use observer::{CallObserver, CallOutcome};
pub use piece::{
    BalancePlan as PieceBalancePlan, DrainPlan as PieceDrainPlan, MoveRequest as PieceMoveRequest,
    PieceDrainFailure, PieceDrainOptions, PieceDrainProgress, PieceMemberFacts, PieceMoveOutcome,
    PieceScan, SkipReason as PieceSkipReason, drain_step as piece_drain_step,
    execute_move as piece_execute_move, plan_balance as piece_plan_balance,
    plan_drain as piece_plan_drain,
};
pub use plan::{
    BalancePlan, BalancePolicy, DEFAULT_MAX_BYTES, DEFAULT_MAX_MOVES, DropRequest, MemberFill,
    MoveRequest, RunLimit, SkipReason, plan_balance,
};
pub use throttle::{
    DEFAULT_BYTES_PER_SECOND, DEFAULT_MAX_CONCURRENT, Permit, Throttle, ThrottleConfig,
    ThrottleConfigError, ThrottleError,
};
pub use view::{CapacityView, LocationScan, MemberView, ScannedLocation, ScannedObject};
