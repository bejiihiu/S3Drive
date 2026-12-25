//! The pool rebalancer's plan, throttle and drain step.
//!
//! This crate decides *what* to move and *how fast*, but never moves a byte. It
//! has three jobs, each a pure function of data the caller already holds:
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
//!   still holds bytes.
//!
//! The byte-moving itself (copy, verify, swap, delete, resume after a crash) is a
//! separate concern and lives outside this crate.
//!
//! ## What this crate does not do
//!
//! - no I/O of its own beyond the throttle's timer: no database, no network, no
//!   clock read by the planner;
//! - no SQL: the caller reads the catalog and hands over plain data;
//! - no execution: it never copies, deletes or transitions a member.

#![warn(missing_docs)]

mod drain;
mod error;
mod plan;
mod throttle;
mod view;

pub use drain::{DrainNext, DrainProgress, DrainState, drain_step};
pub use error::RebalanceError;
pub use plan::{
    BalancePlan, BalancePolicy, DEFAULT_MAX_BYTES, DEFAULT_MAX_MOVES, DropRequest, MemberFill,
    MoveRequest, RunLimit, SkipReason, plan_balance,
};
pub use throttle::{
    DEFAULT_BYTES_PER_SECOND, DEFAULT_MAX_CONCURRENT, Permit, Throttle, ThrottleConfig,
    ThrottleConfigError, ThrottleError,
};
pub use view::{CapacityView, LocationScan, MemberView, ScannedLocation, ScannedObject};
