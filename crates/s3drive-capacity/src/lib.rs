//! The arithmetic of "how much can we still take", for a pool of S3 buckets.
//!
//! One responsibility: turn per-member facts into the four numbers — total, used,
//! reserved, free — and answer the admission question. No I/O, no database, no
//! async, no clock: every timestamp is an argument and every reservation is
//! data the caller already holds.
//!
//! The rules that decide whether a number may be shown at all live in
//! `s3drive-pool` (which mode a pool is in, what a member declares about
//! itself). This crate only does the sums, and it refuses rather than guesses:
//!
//! - `Total` never comes from a provider unless the mode says the provider states
//!   one, and no provider in the survey states free space at all;
//! - `Used` is the *larger* of our ledger and the provider's figure, never the
//!   smaller and never the sum;
//! - `Free` is an admission budget the pool enforces, saturating at zero, with
//!   the reserve kept back so a member is never filled to the last byte;
//! - a write that cannot be honoured is refused with the numbers attached, never
//!   clamped.
//! - a write that cannot be honoured is refused with the numbers attached, never
//!   clamped.
//!
//! ```
//! use s3drive_capacity::{MemberCapacity, PoolLimits, capacity_info, free_of};
//! use s3drive_pool::MemberId;
//!
//! let member = MemberCapacity {
//!     limit: Some(1_000),
//!     indexed_used: 400,
//!     ..MemberCapacity::new(MemberId::new("fast").expect("valid id"))
//! };
//! let limits = PoolLimits::default();
//! assert_eq!(free_of(&member, &limits), 600);
//! assert_eq!(capacity_info(&member, &limits, 0).available, 600);
//! ```

#![warn(missing_docs)]

mod arithmetic;
mod error;
mod info;
mod limits;

pub use arithmetic::{claimed_bytes, free_of, member_total, reserve_floor};
pub use error::{CapacityError, MemberList};
pub use info::{
    CapacityInfo, Confidence, MemberCapacity, REPORT_STALE_AFTER_MS, ReportedUsage, UsageSource,
    capacity_info,
};
pub use limits::PoolLimits;

// The mode and its policy rules are one vocabulary, owned by `s3drive-pool`.
// They are re-exported so a caller wiring the pool together needs one import,
// not two, and so nobody is tempted to define a second `CapacityMode`.
pub use s3drive_pool::{CapacityMode, CapacityPolicy};
