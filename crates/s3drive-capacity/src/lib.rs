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
//!
//! ```
//! use s3drive_capacity::{AdmissionRequest, MemberCapacity, PoolLimits, PoolMember, admit};
//! use s3drive_pool::{MemberHealth, MemberId, MemberLifecycle};
//!
//! let member = MemberCapacity {
//!     limit: Some(1_000),
//!     indexed_used: 400,
//!     ..MemberCapacity::new(MemberId::new("fast").expect("valid id"))
//! };
//! let limits = PoolLimits::default();
//! let admitted = admit(&AdmissionRequest {
//!     limits: &limits,
//!     members: &[PoolMember::new(
//!         member,
//!         MemberHealth::Healthy,
//!         MemberLifecycle::Attached,
//!     )],
//!     target: None,
//!     bytes: 500,
//! })
//! .expect("500 bytes fit in 600 free");
//! assert_eq!(admitted.bytes, 500);
//! assert_eq!(admitted.member.as_str(), "fast");
//! ```

#![warn(missing_docs)]

mod admission;
mod arithmetic;
pub mod chunk;
mod error;
mod info;
mod limits;
pub mod piece;
mod reservation;
mod totals;

pub use admission::{Admission, AdmissionRequest, admit};
pub use arithmetic::{claimed_bytes, free_of, member_total, reserve_floor};
pub use chunk::{
    ChunkCapacity, ChunkEncoding, ChunkUsage, ChunkUsageRow, Footprint, MAX_CHUNK_BYTES,
    Protection, allocation_of, allocation_of_with_domains, footprint, free_alloc,
    protection_footprint, shard_size_for, total_alloc, usage_of,
};
pub use error::{CapacityError, MemberList};
pub use info::{
    CapacityInfo, Confidence, MemberCapacity, REPORT_STALE_AFTER_MS, ReportedUsage, UsageSource,
    capacity_info,
};
pub use limits::PoolLimits;
pub use piece::{CapacityView, admit_piece};
pub use reservation::{Reservation, ReservationBook, ReservationKind};
pub use totals::{PoolMember, PoolTotals, pool_totals};

// The mode and its policy rules are one vocabulary, owned by `s3drive-pool`.
// They are re-exported so a caller wiring the pool together needs one import,
// not two, and so nobody is tempted to define a second `CapacityMode`.
pub use s3drive_pool::{CapacityMode, CapacityPolicy};

// Same reason, one step further: `MemberCapacity` is keyed by a `MemberId`, and a
// caller that holds member ids as strings (the catalog does) has to build one to
// ask the arithmetic anything. Re-exported so such a caller does not need a
// second direct dependency on `s3drive-pool` to spell the key.
pub use s3drive_pool::MemberId;
